use std::sync::Arc;

use super::pool_servers::unpin_returned_claims;
use crate::storage::{DbError, DbResult, LocalDb};
use crate::turso::params;

// WHY: A boot can already own leases when recovery runs. Requeue only generations whose process and heartbeat disappeared.
pub async fn requeue_orphaned_admissions(
    db: &LocalDb,
    workspace: &str,
    current_owner: Option<&str>,
    now: i64,
) -> DbResult<u64> {
    let workspace = workspace.to_string();
    let current_owner = current_owner.map(str::to_string);
    let changed = db
        .write(move |conn| {
            let workspace = workspace.clone();
            let current_owner = current_owner.clone();
            Box::pin(async move {
                let rows = conn
                    .query(
                        "UPDATE runtime_admission_requests
                    SET state='queued',lease_owner=NULL,lease_expires_at=NULL,updated_at=?2
                  WHERE workspace_key=?1 AND state IN ('leased','starting','active')
                    AND (?3 IS NULL OR lease_owner IS NULL OR lease_owner<>?3)
                  RETURNING request_id,claim_json",
                        params![workspace, now, current_owner],
                    )
                    .await?;
                unpin_returned_claims(conn, rows).await
            })
        })
        .await?;
    if changed > 0 {
        db.provider_admission_changed();
    }
    Ok(changed)
}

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
            let sql = "UPDATE runtime_admission_requests SET state=?5,updated_at=?6
                         WHERE request_id=?1 AND lease_owner=?2 AND lease_generation=?3 AND state=?4";
            if to == "queued" {
                let rows = conn.query(
                    &format!("{sql} RETURNING request_id,claim_json"),
                    params![request_id,owner,generation,from,to,now],
                ).await?;
                unpin_returned_claims(conn, rows).await
            } else {
                Ok(conn.execute(sql, params![request_id,owner,generation,from,to,now]).await?)
            }
        })
    }).await?;
    if changed > 0 {
        db.provider_admission_changed();
    }
    Ok(changed == 1)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseRenewal {
    pub request_id: String,
    pub owner: String,
    pub generation: i64,
    pub expires_at: i64,
}

// WHY: Batch renewals keep a parked write from occupying one pool connection per live session.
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
    let changed = db
        .write(move |conn| {
            Box::pin(async move {
                let rows = conn
                    .query(
                        "UPDATE runtime_admission_requests
                SET state='queued',lease_owner=NULL,lease_expires_at=NULL,updated_at=?1
              WHERE state IN ('leased','starting','active') AND lease_expires_at < ?1
              RETURNING request_id,claim_json",
                        (now,),
                    )
                    .await?;
                unpin_returned_claims(conn, rows).await
            })
        })
        .await?;
    if changed > 0 {
        db.provider_admission_changed();
    }
    Ok(changed)
}
