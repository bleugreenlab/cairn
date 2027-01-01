use super::*;
use crate::runtime::RecipientHost;
use cairn_common::ids;
use cairn_db::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::params;
use std::sync::Arc;

#[doc(hidden)]
pub async fn claim(
    db: &LocalDb,
    recipients: Arc<dyn RecipientHost>,
    id: &str,
    now: i64,
    forced: bool,
) -> Result<Option<(ProviderLimitHold, String, String)>, String> {
    let id = id.to_string();
    db.write(move |conn| {
        let (id, recipients) = (id.clone(), recipients.clone());
        Box::pin(async move {
            let Some(hold) = load_conn(conn, &id).await? else { return Ok(None) };
            let ready = if forced { hold.releasable() || hold.allows_agy_quota_rollover() } else { hold.due_at(now).is_some() };
            if !ready || hold.launch_backoff_until().is_some_and(|at| at > now) { return Ok(None) }
            let Some(turn_id) = hold.turn_id.clone() else { return Ok(None) };
            let mut rows = conn.query(
                "SELECT t.session_id FROM jobs j JOIN turns t ON t.id=j.current_turn_id
                 WHERE j.id=?1 AND t.id=?2 AND t.state='yielded' AND t.yield_reason='provider_limit'",
                params![hold.job_id.as_str(), turn_id.as_str()],
            ).await?;
            let Some(row) = rows.next().await? else {
                drop(rows);
                set_state_conn(conn, &id, "superseded", now).await?;
                return Ok(None)
            };
            let session_id = row.text(0)?;
            drop(rows);
            if job_ineligible_conn(conn, &hold.job_id).await? {
                set_state_conn(conn, &id, "cancelled", now).await?;
                return Ok(None);
            }
            if recipients.job_is_fenced(conn, &hold.job_id).await? {
                set_state_conn(conn, &id, "superseded", now).await?;
                return Ok(None);
            }
            let successor = ids::mint_child(&hold.job_id);
            conn.execute(
                "INSERT INTO turns (id,session_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at)
                 SELECT ?1,?2,?3,COALESCE(MAX(sequence),0)+1,?4,'pending','wait_resolved',?5,?5 FROM turns WHERE session_id=?2",
                params![successor.as_str(), session_id.as_str(), hold.job_id.as_str(), turn_id.as_str(), now],
            ).await?;
            let changed = conn.execute(
                "UPDATE jobs SET current_turn_id=?1, updated_at=?2 WHERE id=?3 AND current_turn_id=?4",
                params![successor.as_str(), now, hold.job_id.as_str(), turn_id.as_str()],
            ).await?;
            if changed != 1 {
                return Err(DbError::internal("provider hold lost its head during claim".to_string()));
            }
            let _ = cairn_db::stored_status::notifications::turn_started(
                conn,
                &hold.job_id,
                &successor,
                now,
            )
            .await?;
            conn.execute(
                "UPDATE provider_limit_holds SET state='resolved', resolved_at=?1, updated_at=?1 WHERE id=?2",
                params![now, id],
            ).await?;
            store_no_hold(conn, &hold.job_id).await?;
            let _ = cairn_db::stored_status::jobs::set_head_turn(
                conn,
                &hold.job_id,
                cairn_db::stored_status::jobs::HeadTurn::Running,
                now,
            )
            .await?;
            Ok(Some((hold, successor, session_id)))
        })
    }).await.map_err(|error| error.to_string())
}

#[doc(hidden)]
pub async fn claim_supply_hold(
    db: &LocalDb,
    recipients: Arc<dyn RecipientHost>,
    hold: &ProviderLimitHold,
    now: i64,
) -> Result<bool, String> {
    let hold = hold.clone();
    db.write(move |conn| {
        let (hold, recipients) = (hold.clone(), recipients.clone());
        Box::pin(async move {
            let Some(current) = load_conn(conn, &hold.id).await? else { return Ok(false) };
            if !current.releasable() || current.launch_backoff_until().is_some_and(|at| at > now) { return Ok(false) }
            // WHY: a message can join the hold after its release read it, and the release delivers what it read.
            if current.resume_json != hold.resume_json { return Ok(false) }
            let waits = match hold.kind {
                HoldKind::Launch => {
                    "SELECT 1 FROM jobs WHERE id=?1 AND status='pending' AND ?2 IS NULL"
                }
                _ => "SELECT 1 FROM jobs WHERE id=?1 AND current_turn_id=?2",
            };
            let mut rows = conn
                .query(waits, params![hold.job_id.as_str(), hold.turn_id.as_deref().filter(|_| hold.kind == HoldKind::Resume)])
                .await?;
            let still = rows.next().await?.is_some();
            drop(rows);
            if !still {
                set_state_conn(conn, &hold.id, "superseded", now).await?;
                return Ok(false);
            }
            if job_ineligible_conn(conn, &hold.job_id).await? {
                set_state_conn(conn, &hold.id, "cancelled", now).await?;
                return Ok(false);
            }
            if recipients.job_is_fenced(conn, &hold.job_id).await? {
                set_state_conn(conn, &hold.id, "superseded", now).await?;
                return Ok(false);
            }
            settle_saved_turn_conn(conn, &current, now).await?;
            conn.execute(
                "UPDATE provider_limit_holds SET state='resolved', resolved_at=?1, updated_at=?1 WHERE id=?2 AND state='active'",
                params![now, hold.id.as_str()],
            )
            .await?;
            store_no_hold(conn, &hold.job_id).await?;
            Ok(true)
        })
    })
    .await
    .map_err(|error| error.to_string())
}
