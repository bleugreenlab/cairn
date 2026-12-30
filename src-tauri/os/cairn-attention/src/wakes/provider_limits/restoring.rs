use super::*;
use crate::runtime::RecipientHost;
use cairn_db::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use std::sync::Arc;

#[doc(hidden)]
pub async fn restore_after_launch_failure(
    db: &LocalDb,
    hold: &ProviderLimitHold,
    successor: &str,
    now: i64,
    error: &str,
) -> Result<bool, String> {
    let hold = hold.clone();
    let successor = successor.to_string();
    let error = error.to_owned();
    db.write(move |conn| {
        let hold = hold.clone();
        let successor = successor.clone();
        let error = error.clone();
        Box::pin(async move {
            let Some(turn_id) = hold.turn_id.clone() else { return Ok(false) };
            let changed = conn.execute(
                "UPDATE turns SET state='cancelled', end_reason='launch_refused', failure_reason=?6,
                        ended_at=?1, updated_at=?1, predecessor_id=NULL
                 WHERE id=?2 AND (state='pending' OR (state='cancelled' AND end_reason='launch_refused'))
                   AND id=(SELECT current_turn_id FROM jobs WHERE id=?3)
                   AND EXISTS (SELECT 1 FROM turns WHERE id=?4 AND state='yielded' AND yield_reason='provider_limit')
                   AND EXISTS (SELECT 1 FROM provider_limit_holds WHERE id=?5 AND state='resolved')",
                params![now, successor.as_str(), hold.job_id.as_str(), turn_id.as_str(), hold.id.as_str(), error.as_str()],
            ).await?;
            conn.on_commit(cairn_db::admission_hint::evidence_changed);
            if changed == 0 { return Ok(false) }
            let restored = conn.execute(
                "UPDATE jobs SET current_turn_id=?1, updated_at=?2 WHERE id=?3 AND current_turn_id=?4",
                params![turn_id.as_str(), now, hold.job_id.as_str(), successor.as_str()],
            ).await?;
            {
                use cairn_db::stored_status::notifications as stored;
                let _ = stored::turn_state_written(conn, &successor, stored::FailureOwner::Operator).await?;
                if restored > 0 {
                    let _ = stored::current_turn_moved(conn, &hold.job_id, Some(&turn_id)).await?;
                }
            }
            let _ = cairn_db::stored_status::jobs::set_head_turn(
                conn,
                &hold.job_id,
                cairn_db::stored_status::jobs::HeadTurn::Idle,
                now,
            )
            .await?;
            restore_failed_hold_conn(conn, &hold.id, now, &error).await?;
            Ok(true)
        })
    }).await.map_err(|error| error.to_string())
}

pub(super) async fn restore_failed_hold_conn(
    conn: &cairn_db::storage::TrackedConnection,
    hold_id: &str,
    now: i64,
    error: &str,
) -> DbResult<()> {
    let mut rows = conn.query(
        "SELECT s.status,s.terminal_reason,j.current_session_id,s.id FROM provider_limit_holds h
         JOIN jobs j ON j.id=h.job_id LEFT JOIN sessions s ON s.id=j.current_session_id WHERE h.id=?1",
        params![hold_id],
    ).await?;
    let terminal_session = if let Some(row) = rows.next().await? {
        let status = row.opt_text(0)?;
        let reason = row.opt_text(1)?;
        if row.opt_text(2)?.is_some() && row.opt_text(3)?.is_none() {
            Some("the current session is missing".to_string())
        } else if status.as_deref() == Some("failed")
            || (status.as_deref() == Some("closed")
                && reason.as_deref() != Some(cairn_domain::ALREADY_TERMINAL_RECONCILED_REASON))
        {
            Some(format!(
                "the current session is {} ({})",
                status.unwrap_or_default(),
                reason.as_deref().unwrap_or("no terminal reason recorded")
            ))
        } else {
            None
        }
    } else {
        None
    };
    drop(rows);
    let permanent = terminal_session.is_some();
    let cause = match terminal_session {
        Some(reason) => format!("{error}; {reason}"),
        None => error.to_string(),
    };
    let failure = serde_json::json!({"at":now,"cause":cause,"retryable":!permanent}).to_string();
    let rows = conn
        .query(
            "UPDATE provider_limit_holds SET state='active',resolved_at=NULL,
               launch_attempts=launch_attempts+1,retry_not_before=?2,
               resume_gate=CASE WHEN ?3 THEN COALESCE(resume_gate,?4) ELSE resume_gate END,
               launch_failures_json=json_insert(launch_failures_json,'$[#]',json(?5)),updated_at=?6
             WHERE id=?1 AND state='resolved'
             RETURNING job_id, boundary_source, retry_not_before, resume_gate",
            params![
                hold_id,
                now.saturating_add(300),
                permanent,
                RESUME_GATE_LAUNCH_FAILED,
                failure,
                now
            ],
        )
        .await?;
    store_returned_standing(conn, rows).await
}

pub async fn resume_hold_attempts(db: &LocalDb, hold_id: &str) -> Result<i64, String> {
    db.query_opt_i64(
        "SELECT launch_attempts FROM provider_limit_holds WHERE id=?1",
        (hold_id.to_string(),),
    )
    .await
    .map(Option::unwrap_or_default)
    .map_err(|error| error.to_string())
}

pub async fn give_up_resume_hold(db: &LocalDb, hold_id: &str) -> Result<(), String> {
    let hold_id = hold_id.to_string();
    db.write(move |conn| {
        let hold_id = hold_id.clone();
        Box::pin(async move {
            let rows = conn
                .query(
                    "UPDATE provider_limit_holds SET state='superseded',updated_at=?2
                      WHERE id=?1 AND state='active' RETURNING job_id",
                    params![hold_id.as_str(), chrono::Utc::now().timestamp()],
                )
                .await?;
            let mut rows = rows;
            let job_id = rows.next().await?.map(|row| row.text(0)).transpose()?;
            drop(rows);
            if let Some(job_id) = job_id {
                let _ = cairn_db::stored_status::jobs::set_hold_standing(
                    conn,
                    &job_id,
                    cairn_db::stored_status::jobs::HoldStanding::None,
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn restore_resume_hold_after_launch_failure(
    recipients: Arc<dyn RecipientHost>,
    db: &LocalDb,
    hold_id: &str,
    now: i64,
    error: &str,
) -> Result<bool, String> {
    let hold_id = hold_id.to_owned();
    let error = error.to_owned();
    db.write(move |conn| {
        let recipients = recipients.clone();
        let hold_id = hold_id.clone();
        let error = error.clone();
        Box::pin(async move {
            restore_resume_claim_conn(&*recipients, conn, &hold_id, now, &error).await
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[doc(hidden)]
pub async fn restore_resume_claim_conn(
    recipients: &dyn RecipientHost,
    conn: &cairn_db::storage::TrackedConnection,
    hold_id: &str,
    now: i64,
    error: &str,
) -> DbResult<bool> {
    restore_resume_claim_inner(recipients, conn, hold_id, now, error).await
}

pub(super) async fn restore_resume_claim_inner(
    recipients: &dyn RecipientHost,
    conn: &cairn_db::storage::TrackedConnection,
    hold_id: &str,
    now: i64,
    error: &str,
) -> DbResult<bool> {
    let Some(hold) = load_conn(conn, hold_id).await? else {
        return Ok(false);
    };
    if hold.kind != HoldKind::Resume || hold.state != "resolved" {
        return Ok(false);
    }
    if job_ineligible_conn(conn, &hold.job_id).await?
        || recipients.job_is_fenced(conn, &hold.job_id).await?
    {
        return Ok(false);
    }
    let mut active = conn
        .query(
            "SELECT id FROM provider_limit_holds WHERE job_id=?1 AND state='active' AND id<>?2",
            params![hold.job_id.as_str(), hold_id],
        )
        .await?;
    let active_id = active.next().await?.map(|row| row.text(0)).transpose()?;
    drop(active);
    if let Some(active_id) = active_id {
        let failure = serde_json::json!({"at":now,"cause":error,"retryable":true}).to_string();
        let carried = conn.query(
            "UPDATE provider_limit_holds SET resume_json=COALESCE(resume_json,?2),
               boundary_source=CASE WHEN ?3 AND COALESCE(json_extract(resume_json,'$.cause'),'system') NOT IN ('addressed','operator') THEN ?4 ELSE boundary_source END,
               created_at=CASE WHEN ?3 AND COALESCE(json_extract(resume_json,'$.cause'),'system') NOT IN ('addressed','operator') THEN ?5 ELSE created_at END,
               retry_not_before=CASE WHEN COALESCE(json_extract(resume_json,'$.cause'),'system') NOT IN ('addressed','operator') THEN MAX(COALESCE(retry_not_before,0),?6) ELSE retry_not_before END,
               launch_attempts=launch_attempts+CASE WHEN COALESCE(json_extract(resume_json,'$.cause'),'system') NOT IN ('addressed','operator') THEN 1 ELSE 0 END,
               launch_failures_json=CASE WHEN COALESCE(json_extract(resume_json,'$.cause'),'system') NOT IN ('addressed','operator') THEN json_insert(launch_failures_json,'$[#]',json(?7)) ELSE launch_failures_json END,
               updated_at=CASE WHEN COALESCE(json_extract(resume_json,'$.cause'),'system') NOT IN ('addressed','operator') THEN ?8 ELSE updated_at END
             WHERE id=?1
             RETURNING job_id, boundary_source, retry_not_before, resume_gate",
            params![
                active_id,
                hold.resume_json.as_deref(),
                hold.is_queue_held(),
                hold.boundary_source.as_str(),
                hold.created_at,
                now.saturating_add(300),
                failure.as_str(),
                now,
            ],
        )
        .await?;
        store_returned_standing(conn, carried).await?;
        conn.execute(
            "UPDATE provider_limit_holds SET state='superseded',launch_attempts=launch_attempts+1,
               launch_failures_json=json_insert(launch_failures_json,'$[#]',json(?2)),updated_at=?3 WHERE id=?1 AND state='resolved'",
            params![hold_id,failure,now],
        ).await?;
        return Ok(true);
    }
    let Some(original) = hold.turn_id.as_deref() else {
        return Ok(false);
    };
    let mut heads = conn
        .query(
            "SELECT t.id,t.predecessor_id,t.state,t.end_reason FROM jobs j
           JOIN turns t ON t.id=j.current_turn_id WHERE j.id=?1",
            params![hold.job_id.as_str()],
        )
        .await?;
    let Some(head) = heads.next().await? else {
        return Ok(false);
    };
    let current = head.text(0)?;
    let predecessor = head.opt_text(1)?;
    let state = head.text(2)?;
    let end_reason = head.opt_text(3)?;
    drop(heads);
    let durable_wait = hold
        .resume_json
        .as_deref()
        .and_then(|json| serde_json::from_str::<serde_json::Value>(json).ok())
        .and_then(|value| {
            value
                .get("durable_wait")
                .and_then(|id| id.as_str())
                .map(str::to_owned)
        });
    if let Some(wait_id) = durable_wait.as_deref() {
        let mut waits = conn
            .query(
                "SELECT state,successor_turn_id FROM agent_waits WHERE id=?1",
                params![wait_id],
            )
            .await?;
        let wait = waits
            .next()
            .await?
            .map(|row| Ok::<_, DbError>((row.text(0)?, row.opt_text(1)?)))
            .transpose()?;
        drop(waits);
        if let Some((wait_state, successor)) = wait {
            if wait_state == "cancelled" {
                return Ok(false);
            }
            if wait_state == "resolved" {
                if successor.as_deref() != Some(current.as_str())
                    || !(state == "pending"
                        || (state == "cancelled"
                            && end_reason.as_deref() == Some("launch_refused")))
                {
                    return Ok(false);
                }
                let revived = conn.execute("UPDATE agent_waits SET state='resolving',resolved_at=NULL WHERE id=?1 AND state='resolved'", params![wait_id]).await?;
                if revived > 0 {
                    let _ =
                        cairn_db::stored_status::jobs::add_open_cairn_waits(conn, &hold.job_id, 1)
                            .await?;
                }
            }
        }
    }
    let mut resting_head = original.to_owned();
    if current == original && (state == "running" || (state == "pending" && durable_wait.is_none()))
    {
        return Ok(false);
    }
    let refused_again = durable_wait.is_some() && state != "pending";
    if current != original || refused_again {
        if (current != original && predecessor.as_deref() != Some(original))
            || !(state == "pending"
                || (state == "cancelled" && end_reason.as_deref() == Some("launch_refused")))
        {
            return Ok(false);
        }
        crate::push::revert_turn_deliveries_conn(
            conn,
            &current,
            crate::push::TurnDelivery::NeverSent,
        )
        .await?;
        conn.execute(
            "UPDATE runs SET status='exited',exit_reason='launch_superseded',exited_at=?2,updated_at=?2
              WHERE id=(SELECT run_id FROM turns WHERE id=?1) AND status='starting' AND started_at IS NULL",
            params![current.as_str(),now],
        ).await?;
        if let Some(wait_id) = durable_wait {
            let changed = conn
                .execute(
                    "UPDATE turns SET state='pending',end_reason=NULL,ended_at=NULL,updated_at=?2
                  WHERE id=?1 AND EXISTS (SELECT 1 FROM agent_waits
                    WHERE id=?3 AND state='resolving' AND successor_turn_id=?1)",
                    params![current.as_str(), now, wait_id],
                )
                .await?;
            if changed == 0 {
                return Ok(false);
            }
            let _ = cairn_db::stored_status::notifications::turn_state_written(
                conn,
                &current,
                cairn_db::stored_status::notifications::FailureOwner::Operator,
            )
            .await?;
            let _ = cairn_db::stored_status::jobs::set_head_turn(
                conn,
                &hold.job_id,
                cairn_db::stored_status::jobs::HeadTurn::Running,
                now,
            )
            .await?;
            resting_head = current;
        } else {
            conn.execute(
                "UPDATE turns SET state='cancelled',end_reason='launch_refused',ended_at=?2,
                   updated_at=?2,predecessor_id=NULL,failure_reason=?3 WHERE id=?1",
                params![current.as_str(), now, error],
            )
            .await?;
            let restored = conn.execute(
                "UPDATE jobs SET current_turn_id=?2,updated_at=?3 WHERE id=?1 AND current_turn_id=?4",
                params![hold.job_id.as_str(),original,now,current.as_str()],
            ).await?;
            {
                use cairn_db::stored_status::notifications as stored;
                let _ = stored::turn_state_written(conn, &current, stored::FailureOwner::Operator)
                    .await?;
                if restored > 0 {
                    let _ = stored::current_turn_moved(conn, &hold.job_id, Some(original)).await?;
                }
            }
            let _ = cairn_db::stored_status::jobs::set_head_turn(
                conn,
                &hold.job_id,
                cairn_db::stored_status::jobs::HeadTurn::Idle,
                now,
            )
            .await?;
        }
    }
    conn.execute(
        "UPDATE provider_limit_holds SET turn_id=?2 WHERE id=?1 AND state='resolved'",
        params![hold_id, resting_head],
    )
    .await?;
    restore_failed_hold_conn(conn, hold_id, now, error).await?;
    conn.on_commit(cairn_db::admission_hint::evidence_changed);
    Ok(true)
}

#[doc(hidden)]
pub async fn restore_provider_hold_after_admission_failure(
    db: &LocalDb,
    recipients: Arc<dyn RecipientHost>,
    successor: &str,
    now: i64,
    error: &str,
) -> Result<bool, String> {
    let successor_id = successor.to_string();
    let hold = db.read(move |conn| {
        let successor_id = successor_id.clone();
        Box::pin(async move {
            let mut rows = conn.query(
                "SELECT h.id FROM provider_limit_holds h
                 JOIN turns t ON t.job_id=h.job_id AND (t.predecessor_id=h.turn_id OR
                   (h.kind='resume' AND t.id=h.turn_id AND EXISTS (
                     SELECT 1 FROM agent_waits aw WHERE aw.job_id=h.job_id AND aw.successor_turn_id=t.id
                       AND aw.id=json_extract(h.resume_json,'$.durable_wait'))))
                 WHERE t.id=?1 AND h.state='resolved'
                   AND ((h.kind='yield' AND t.start_reason='wait_resolved') OR h.kind='resume')
                   AND (t.state='pending' OR (t.state='cancelled' AND t.end_reason='launch_refused'))
                 ORDER BY h.created_at DESC LIMIT 1",
                (successor_id.as_str(),),
            ).await?;
            let id = rows.next().await?.map(|row| row.text(0)).transpose()?;
            drop(rows);
            match id {
                Some(id) => load_conn(conn, &id).await,
                None => Ok(None),
            }
        })
    }).await.map_err(|error| error.to_string())?;
    let Some(hold) = hold else { return Ok(false) };
    if hold.kind == HoldKind::Resume {
        // WHY: The caller's launch lock prevents a successor from launching during restore.
        let (hold_id, job_id, successor) =
            (hold.id.clone(), hold.job_id.clone(), successor.to_owned());
        let error = error.to_owned();
        db.write(move |conn| {
            let (error, recipients) = (error.clone(), recipients.clone());
            let (hold_id, job_id, successor) = (hold_id.clone(), job_id.clone(), successor.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM jobs WHERE id=?1 AND current_turn_id=?2",
                        params![job_id, successor],
                    )
                    .await?;
                let ours = rows.next().await?.is_some();
                drop(rows);
                if ours {
                    restore_resume_claim_conn(&*recipients, conn, &hold_id, now, &error).await?;
                }
                Ok(())
            })
        })
        .await
        .map_err(|error| error.to_string())?;
        return Ok(true);
    }
    restore_after_launch_failure(db, &hold, successor, now, error).await?;
    Ok(true)
}
