use super::*;
use cairn_db::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;

#[doc(hidden)]
pub async fn load_conn(
    conn: &cairn_db::storage::TrackedConnection,
    id: &str,
) -> DbResult<Option<ProviderLimitHold>> {
    let mut rows = conn
        .query(
            &format!("SELECT {COLUMNS} FROM provider_limit_holds WHERE id=?1"),
            (id,),
        )
        .await?;
    rows.next().await?.as_ref().map(from_row).transpose()
}

pub fn qualified_columns(table: &str) -> String {
    COLUMNS
        .split(", ")
        .map(|column| format!("{table}.{column}"))
        .collect::<Vec<_>>()
        .join(", ")
}

pub async fn older_outage_hold(db: &LocalDb, hold: &ProviderLimitHold) -> Result<bool, String> {
    db.query_opt_i64(
        "SELECT 1 FROM provider_limit_holds
          WHERE state = 'active' AND kind = 'resume' AND backend = ?1
            AND subject LIKE 'outage:%' AND id <> ?2
            AND (created_at < ?3 OR (created_at = ?3 AND id < ?2))
          LIMIT 1",
        params![hold.backend.as_str(), hold.id.as_str(), hold.created_at],
    )
    .await
    .map(|row| row.is_some())
    .map_err(|error| error.to_string())
}

pub async fn active_supply_hold(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<ProviderLimitHold>, String> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move { active_supply_hold_conn(conn, &job_id).await })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn active_supply_hold_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<ProviderLimitHold>> {
    let columns = COLUMNS
        .split(", ")
        .map(|column| format!("supply_hold.{column}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut rows = conn
        .query(
            &format!(
                "SELECT {columns} FROM jobs j
                 JOIN provider_limit_holds supply_hold ON supply_hold.job_id = j.id
                 WHERE j.id = ?1 AND {}",
                cairn_db::supply_hold_owns_job_sql!()
            ),
            (job_id,),
        )
        .await?;
    rows.next().await?.as_ref().map(from_row).transpose()
}

pub(super) const ORPHANED_HOLD: &str = "state='active' AND (
           EXISTS (SELECT 1 FROM jobs j
             LEFT JOIN executions e ON e.id=j.execution_id
             LEFT JOIN issues i ON i.id=COALESCE(j.issue_id,e.issue_id)
             LEFT JOIN threads th ON th.id=j.thread_id
             WHERE j.id=provider_limit_holds.job_id
               AND (j.status='cancelled' OR i.merged_at IS NOT NULL
                    OR i.closed_at IS NOT NULL OR i.done_at IS NOT NULL
                     OR th.status<>'active'))
           OR (kind='yield' AND NOT EXISTS (
              SELECT 1 FROM jobs j JOIN turns t ON t.id=j.current_turn_id
              WHERE j.id=provider_limit_holds.job_id AND t.id=provider_limit_holds.turn_id
                AND ((t.state='yielded' AND t.yield_reason='provider_limit')
                  OR (provider_limit_holds.boundary_source='queue' AND t.state='running'))))
           OR (kind='launch' AND NOT EXISTS (
              SELECT 1 FROM jobs j WHERE j.id=provider_limit_holds.job_id AND j.status='pending'))
           OR (kind='resume' AND NOT EXISTS (
              SELECT 1 FROM jobs j WHERE j.id=provider_limit_holds.job_id
                AND j.current_turn_id=provider_limit_holds.turn_id AND j.status<>'cancelled')))";

pub async fn supersede_orphaned_provider_limit_holds(
    db: &LocalDb,
    now: i64,
) -> Result<u64, String> {
    let orphaned = db
        .query_opt_i64(
            format!("SELECT 1 FROM provider_limit_holds WHERE {ORPHANED_HOLD} LIMIT 1"),
            (),
        )
        .await
        .map_err(|error| error.to_string())?;
    if orphaned.is_none() {
        return Ok(0);
    }
    retire_holds_where(db, "superseded", ORPHANED_HOLD, now).await
}

pub async fn retire_holds_where(
    db: &LocalDb,
    state: &'static str,
    predicate: &'static str,
    now: i64,
) -> Result<u64, String> {
    db.write(move |conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    format!(
                        "UPDATE provider_limit_holds SET state=?2, updated_at=?1 WHERE {predicate} RETURNING job_id"
                    ),
                    params![now, state],
                )
                .await?;
            let mut jobs = Vec::new();
            while let Some(row) = rows.next().await? {
                jobs.push(row.text(0)?);
            }
            drop(rows);
            for job in &jobs {
                store_no_hold(conn, job).await?;
            }
            Ok(jobs.len() as u64)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn load_active_provider_limit_holds(
    db: &LocalDb,
) -> Result<Vec<ProviderLimitHold>, String> {
    db.query_all(
        format!("SELECT {COLUMNS} FROM provider_limit_holds WHERE state='active'"),
        (),
        from_row,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn active_provider_hold(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<ProviderLimitHold>, String> {
    db.query_opt(
        format!(
            "SELECT {COLUMNS} FROM provider_limit_holds
              WHERE job_id = ?1 AND state = 'active' AND boundary_source <> 'queue'
              ORDER BY created_at DESC LIMIT 1"
        ),
        (job_id.to_string(),),
        from_row,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn cancel_provider_limit_holds_for_job(db: &LocalDb, job_id: &str) -> Result<(), String> {
    let job_id = job_id.to_string();
    db.write(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let cancelled = conn
                .execute(
                    "UPDATE provider_limit_holds SET state='cancelled', updated_at=?1 WHERE job_id=?2 AND state='active'",
                    params![chrono::Utc::now().timestamp(), job_id.as_str()],
                )
                .await?;
            if cancelled > 0 {
                store_no_hold(conn, &job_id).await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn cancel_provider_limit_holds_for_jobs_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_ids_json: &str,
    now: i64,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "UPDATE provider_limit_holds SET state='cancelled', updated_at=?1
              WHERE job_id IN (SELECT value FROM json_each(?2)) AND state='active'
             RETURNING job_id",
            params![now, job_ids_json],
        )
        .await?;
    let mut held = Vec::new();
    while let Some(row) = rows.next().await? {
        let job: String = row.text(0)?;
        if !held.contains(&job) {
            held.push(job);
        }
    }
    drop(rows);
    for job in &held {
        store_no_hold(conn, job).await?;
    }
    Ok(())
}

pub async fn cancel_stale_queue_yield(db: &LocalDb, hold_id: &str, now: i64) -> Result<(), String> {
    let hold_id = hold_id.to_owned();
    db.write(move |conn| {
        let hold_id = hold_id.clone();
        Box::pin(async move { set_state_conn(conn, &hold_id, "superseded", now).await })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn set_state_conn(
    conn: &cairn_db::storage::TrackedConnection,
    id: &str,
    state: &str,
    now: i64,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "UPDATE provider_limit_holds SET state=?1, updated_at=?2 WHERE id=?3 AND state='active'
             RETURNING job_id",
            params![state, now, id],
        )
        .await?;
    let retired = rows.next().await?.map(|row| row.text(0)).transpose()?;
    drop(rows);
    if let Some(job) = retired {
        store_no_hold(conn, &job).await?;
    }
    Ok(())
}

pub(super) async fn job_ineligible_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT j.status, i.merged_at, COALESCE(i.closed_at, i.done_at), th.status
             FROM jobs j
             LEFT JOIN executions e ON e.id=j.execution_id
             LEFT JOIN issues i ON i.id=COALESCE(j.issue_id,e.issue_id)
             LEFT JOIN threads th ON th.id=j.thread_id
             WHERE j.id=?1",
            (job_id,),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(true);
    };
    Ok(row.text(0)? == "cancelled"
        || row.opt_i64(1)?.is_some()
        || row.opt_i64(2)?.is_some()
        || row.opt_text(3)?.is_some_and(|status| status != "active"))
}

pub async fn store_active_standing(
    conn: &cairn_db::storage::TrackedConnection,
    hold: &ProviderLimitHold,
) -> DbResult<()> {
    use cairn_db::stored_status::jobs::{set_hold_standing, HoldStanding};
    let standing = HoldStanding::of_active(
        &hold.boundary_source,
        hold.retry_not_before,
        hold.resume_gate.as_deref(),
    );
    let _ = set_hold_standing(conn, &hold.job_id, standing).await?;
    Ok(())
}

pub(super) async fn store_no_hold(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<()> {
    use cairn_db::stored_status::jobs::{set_hold_standing, HoldStanding};
    let _ = set_hold_standing(conn, job_id, HoldStanding::None).await?;
    Ok(())
}

pub(super) async fn store_returned_standing(
    conn: &cairn_db::storage::TrackedConnection,
    mut rows: cairn_db::storage::TrackedRows,
) -> DbResult<()> {
    use cairn_db::stored_status::jobs::{set_hold_standing, HoldStanding};
    let mut left = Vec::new();
    while let Some(row) = rows.next().await? {
        left.push((
            row.text(0)?,
            row.text(1)?,
            row.opt_i64(2)?,
            row.opt_text(3)?,
        ));
    }
    drop(rows);
    for (job, source, retry, gate) in left {
        let _ = set_hold_standing(
            conn,
            &job,
            HoldStanding::of_active(&source, retry, gate.as_deref()),
        )
        .await?;
    }
    Ok(())
}
