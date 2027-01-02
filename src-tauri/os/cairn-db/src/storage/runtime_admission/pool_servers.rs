use super::model::{decode_json, encode_json, PreparedRuntimeCapability, RuntimeResourceClaim};
use super::pending::ordinary_launch_key;
use crate::storage::{DbResult, LocalDb, RowExt};
use crate::turso::params;

pub const CODEX_POOL_SERVER_LANE: &str = "codex-session-process";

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

pub async fn pool_server(db: &LocalDb, server_id: &str) -> DbResult<Option<PoolServerRecord>> {
    db.query_opt(
        format!("SELECT {POOL_SERVER_COLUMNS} FROM codex_pool_servers WHERE server_id=?1"),
        (server_id.to_string(),),
        pool_server_from_row,
    )
    .await
}

pub async fn pool_servers(db: &LocalDb) -> DbResult<Vec<PoolServerRecord>> {
    db.query_all(
        format!("SELECT {POOL_SERVER_COLUMNS} FROM codex_pool_servers ORDER BY started_at"),
        (),
        pool_server_from_row,
    )
    .await
}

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

pub(in crate::storage) async fn unpin_returned_claims(
    conn: &crate::storage::TrackedConnection,
    mut rows: crate::storage::TrackedRows,
) -> DbResult<u64> {
    let mut returned = Vec::new();
    while let Some(row) = rows.next().await? {
        returned.push((row.text(0)?, row.text(1)?));
    }
    drop(rows);
    for (request_id, claim_json) in &returned {
        let claim: RuntimeResourceClaim = decode_json(claim_json, "runtime resource claim")?;
        if let Some((pool, _)) = claim
            .server_instance_key
            .as_deref()
            .filter(|key| key.starts_with("codex:"))
            .and_then(|key| key.split_once('#'))
        {
            write_claim_server(conn, request_id, pool).await?;
        }
    }
    Ok(returned.len() as u64)
}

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
