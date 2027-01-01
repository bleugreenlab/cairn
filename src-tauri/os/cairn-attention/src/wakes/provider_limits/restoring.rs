use super::*;
use crate::runtime::RecipientHost;
use cairn_db::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use std::sync::Arc;

// WHY: a restart settles a successor that never started before any hold is recovered, so its end
// reason names the restart. A successor that started may have sent its input and is never undone.
const UNDRIVEN_SUCCESSOR: &str = "(state='pending' OR (state='cancelled'
    AND (end_reason='launch_refused'
      OR (started_at IS NULL AND end_reason IN ('orphaned_pending','host_restart')))))";

#[derive(Clone, Debug)]
pub(super) enum Rollback {
    Failed(String),
    SignIn {
        wait: CapacityRefusal,
        account: Option<String>,
    },
}

impl Rollback {
    fn reason(&self) -> &str {
        match self {
            Self::Failed(error) => error,
            Self::SignIn { wait, .. } => &wait.reason,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClaimReturn {
    Restored,
    Superseded,
    NotRestored(&'static str),
}

const JOB_ENDED: &str = "its job has ended";
const HOLD_CHANGED: &str = "the hold is no longer the claim this launch came from";
const HEAD_CHANGED: &str = "the turn the hold rests on can no longer be returned to";
const WAIT_ENDED: &str = "the wait it answers has ended";

#[doc(hidden)]
pub async fn restore_after_launch_failure(
    db: &LocalDb,
    hold: &ProviderLimitHold,
    successor: &str,
    now: i64,
    error: &str,
) -> Result<bool, String> {
    let (hold, successor) = (hold.clone(), successor.to_string());
    let rollback = Rollback::Failed(error.to_owned());
    db.write(move |conn| {
        let (hold, successor, rollback) = (hold.clone(), successor.clone(), rollback.clone());
        Box::pin(async move {
            restore_yield_claim_conn(conn, &hold, &successor, now, &rollback)
                .await
                .map(|returned| returned == ClaimReturn::Restored)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn restore_yield_claim_conn(
    conn: &cairn_db::storage::TrackedConnection,
    hold: &ProviderLimitHold,
    successor: &str,
    now: i64,
    rollback: &Rollback,
) -> DbResult<ClaimReturn> {
    let Some(turn_id) = hold.turn_id.as_deref() else {
        return Ok(ClaimReturn::NotRestored(HEAD_CHANGED));
    };
    let changed = conn
        .execute(
            &format!(
                "UPDATE turns SET state='cancelled', end_reason='launch_refused', failure_reason=?6,
                        ended_at=?1, updated_at=?1, predecessor_id=NULL
                 WHERE id=?2 AND {UNDRIVEN_SUCCESSOR}
                   AND id=(SELECT current_turn_id FROM jobs WHERE id=?3)
                   AND EXISTS (SELECT 1 FROM turns WHERE id=?4 AND state='yielded' AND yield_reason='provider_limit')
                   AND EXISTS (SELECT 1 FROM provider_limit_holds WHERE id=?5 AND state='resolved')"
            ),
            params![
                now,
                successor,
                hold.job_id.as_str(),
                turn_id,
                hold.id.as_str(),
                rollback.reason()
            ],
        )
        .await?;
    conn.on_commit(cairn_db::admission_hint::evidence_changed);
    if changed == 0 {
        return Ok(ClaimReturn::NotRestored(HEAD_CHANGED));
    }
    let restored = conn
        .execute(
            "UPDATE jobs SET current_turn_id=?1, updated_at=?2 WHERE id=?3 AND current_turn_id=?4",
            params![turn_id, now, hold.job_id.as_str(), successor],
        )
        .await?;
    {
        use cairn_db::stored_status::notifications as stored;
        let _ = stored::turn_state_written(conn, successor, stored::FailureOwner::Operator).await?;
        if restored > 0 {
            let _ = stored::current_turn_moved(conn, &hold.job_id, Some(turn_id)).await?;
        }
    }
    let _ = cairn_db::stored_status::jobs::set_head_turn(
        conn,
        &hold.job_id,
        cairn_db::stored_status::jobs::HeadTurn::Idle,
        now,
    )
    .await?;
    reactivate_hold_conn(conn, &hold.id, now, rollback).await?;
    Ok(ClaimReturn::Restored)
}

async fn reactivate_hold_conn(
    conn: &cairn_db::storage::TrackedConnection,
    hold_id: &str,
    now: i64,
    rollback: &Rollback,
) -> DbResult<()> {
    match rollback {
        Rollback::Failed(error) => restore_failed_hold_conn(conn, hold_id, now, error).await,
        Rollback::SignIn { wait, account } => {
            rest_hold_on_sign_ins_conn(conn, hold_id, now, wait, account.as_deref()).await
        }
    }
}

async fn rest_hold_on_sign_ins_conn(
    conn: &cairn_db::storage::TrackedConnection,
    hold_id: &str,
    now: i64,
    wait: &CapacityRefusal,
    account: Option<&str>,
) -> DbResult<()> {
    let Some(hold) = load_conn(conn, hold_id).await? else {
        return Ok(());
    };
    let mut history: Vec<serde_json::Value> =
        serde_json::from_str(&hold.launch_failures_json).unwrap_or_default();
    // WHY: a hold already waiting on its sign-in is claimed only after a probe read one, so a second
    // refusal means the probe and the launch disagree, and retrying at once would loop. The first
    // refusal sets no backoff, so the sign-in becoming readable releases it straight away.
    let refused_again = history
        .last()
        .is_some_and(|last| last.get("sign_in_wait").is_some());
    if refused_again {
        history.pop();
    }
    let mut entry = serde_json::json!({"at": now, "cause": wait.reason, "sign_in_wait": true});
    if refused_again {
        entry["retryable"] = true.into();
    }
    history.push(entry);
    let retry = if refused_again {
        Some(now.saturating_add(300))
    } else {
        (hold.kind == HoldKind::Yield).then(|| now.saturating_add(SUPPLY_RECHECK_SECS))
    };
    let source = (hold.kind.is_supply() || hold.is_queue_held()).then_some(if retry.is_some() {
        "supply_reset"
    } else {
        "recheck"
    });
    let rows = conn
        .query(
            "UPDATE provider_limit_holds SET state='active', resolved_at=NULL, retry_not_before=?2,
               boundary_account_id=NULL, boundary_source=COALESCE(?3, boundary_source),
               subject=?4, observed_text=?5, launch_failures_json=?6,
               login_account_id=COALESCE(?7, login_account_id), updated_at=?8
             WHERE id=?1 AND state='resolved'
             RETURNING job_id, boundary_source, retry_not_before, resume_gate",
            params![
                hold_id,
                retry,
                source,
                wait.subject.as_str(),
                wait.reason.as_str(),
                serde_json::Value::from(history).to_string(),
                account,
                now
            ],
        )
        .await?;
    store_returned_standing(conn, rows).await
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
    give_up_hold(db, hold_id, None).await
}

// WHY: a message can join the hold after the caller judged that it has nothing left to deliver.
pub async fn give_up_hold_as_read(db: &LocalDb, hold: &ProviderLimitHold) -> Result<(), String> {
    give_up_hold(db, &hold.id, Some(hold.resume_json.clone())).await
}

async fn give_up_hold(
    db: &LocalDb,
    hold_id: &str,
    read_as: Option<Option<String>>,
) -> Result<(), String> {
    let hold_id = hold_id.to_string();
    db.write(move |conn| {
        let (hold_id, read_as) = (hold_id.clone(), read_as.clone());
        Box::pin(async move {
            let rows = conn
                .query(
                    "UPDATE provider_limit_holds SET state='superseded',updated_at=?2
                      WHERE id=?1 AND state='active' AND (?3 OR resume_json IS ?4) RETURNING job_id",
                    params![
                        hold_id.as_str(),
                        chrono::Utc::now().timestamp(),
                        read_as.is_none(),
                        read_as.as_ref().and_then(|json| json.as_deref())
                    ],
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
    restore_resume_claim_inner(
        recipients,
        conn,
        hold_id,
        now,
        &Rollback::Failed(error.to_owned()),
    )
    .await
    .map(|returned| returned == ClaimReturn::Restored)
}

async fn restore_resume_claim_inner(
    recipients: &dyn RecipientHost,
    conn: &cairn_db::storage::TrackedConnection,
    hold_id: &str,
    now: i64,
    rollback: &Rollback,
) -> DbResult<ClaimReturn> {
    let Some(hold) = load_conn(conn, hold_id).await? else {
        return Ok(ClaimReturn::NotRestored(HOLD_CHANGED));
    };
    if hold.kind != HoldKind::Resume || hold.state != "resolved" {
        return Ok(ClaimReturn::NotRestored(HOLD_CHANGED));
    }
    if job_ineligible_conn(conn, &hold.job_id).await? {
        return Ok(ClaimReturn::NotRestored(JOB_ENDED));
    }
    if recipients.job_is_fenced(conn, &hold.job_id).await? {
        return Ok(ClaimReturn::Superseded);
    }
    let mut active = conn
        .query(
            "SELECT id FROM provider_limit_holds WHERE job_id=?1 AND state='active' AND id<>?2",
            params![hold.job_id.as_str(), hold_id],
        )
        .await?;
    let active_id = active.next().await?.map(|row| row.text(0)).transpose()?;
    drop(active);
    if let (Some(active_id), Rollback::SignIn { account, .. }) = (&active_id, rollback) {
        conn.execute(
            "UPDATE provider_limit_holds SET resume_json=COALESCE(resume_json,?2),
               login_account_id=COALESCE(login_account_id,?3) WHERE id=?1",
            params![
                active_id.as_str(),
                hold.resume_json.as_deref(),
                account.as_deref()
            ],
        )
        .await?;
        conn.execute(
            "UPDATE provider_limit_holds SET state='superseded',updated_at=?2
              WHERE id=?1 AND state='resolved'",
            params![hold_id, now],
        )
        .await?;
        return Ok(ClaimReturn::Restored);
    }
    if let Some(active_id) = active_id {
        let failure =
            serde_json::json!({"at":now,"cause":rollback.reason(),"retryable":true}).to_string();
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
        return Ok(ClaimReturn::Restored);
    }
    let Some(original) = hold.turn_id.as_deref() else {
        return Ok(ClaimReturn::NotRestored(HEAD_CHANGED));
    };
    let mut heads = conn
        .query(
            "SELECT t.id,t.predecessor_id,t.state,t.end_reason,t.started_at IS NOT NULL FROM jobs j
           JOIN turns t ON t.id=j.current_turn_id WHERE j.id=?1",
            params![hold.job_id.as_str()],
        )
        .await?;
    let Some(head) = heads.next().await? else {
        return Ok(ClaimReturn::NotRestored(HEAD_CHANGED));
    };
    let current = head.text(0)?;
    let predecessor = head.opt_text(1)?;
    let state = head.text(2)?;
    let end_reason = head.opt_text(3)?;
    let started = head.i64(4)? != 0;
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
    let mut wait_can_resume = durable_wait.is_none();
    let mut wait_was_resolved = false;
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
                return Ok(ClaimReturn::NotRestored(WAIT_ENDED));
            }
            let answers_wait = successor.as_deref() == Some(current.as_str());
            wait_was_resolved = wait_state == "resolved";
            if wait_was_resolved
                && !(answers_wait
                    && (state == "pending"
                        || (state == "cancelled"
                            && end_reason.as_deref() == Some("launch_refused"))))
            {
                return Ok(ClaimReturn::NotRestored(WAIT_ENDED));
            }
            wait_can_resume = answers_wait && (wait_was_resolved || wait_state == "resolving");
        }
    }
    let mut resting_head = original.to_owned();
    let cut_by_restart = durable_wait.is_none()
        && matches!(
            end_reason.as_deref(),
            Some("orphaned_pending" | "host_restart")
        );
    if current == original && (state == "running" || (state == "pending" && durable_wait.is_none()))
    {
        return Ok(ClaimReturn::NotRestored(HEAD_CHANGED));
    }
    let refused_again = durable_wait.is_some() && state != "pending";
    let undoes_successor = current != original || refused_again;
    if undoes_successor {
        if (current != original && predecessor.as_deref() != Some(original))
            || !(state == "pending"
                || (state == "cancelled"
                    && (end_reason.as_deref() == Some("launch_refused")
                        || (cut_by_restart && !started))))
        {
            return Ok(ClaimReturn::NotRestored(HEAD_CHANGED));
        }
        if !wait_can_resume {
            return Ok(ClaimReturn::NotRestored(WAIT_ENDED));
        }
    }
    if let (true, Some(wait_id)) = (wait_was_resolved, durable_wait.as_deref()) {
        let revived = conn.execute("UPDATE agent_waits SET state='resolving',resolved_at=NULL WHERE id=?1 AND state='resolved'", params![wait_id]).await?;
        if revived > 0 {
            let _ =
                cairn_db::stored_status::jobs::add_open_cairn_waits(conn, &hold.job_id, 1).await?;
        }
    }
    if undoes_successor {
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
        if durable_wait.is_some() {
            conn.execute(
                "UPDATE turns SET state='pending',end_reason=NULL,ended_at=NULL,updated_at=?2
                  WHERE id=?1",
                params![current.as_str(), now],
            )
            .await?;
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
                params![current.as_str(), now, rollback.reason()],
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
    reactivate_hold_conn(conn, hold_id, now, rollback).await?;
    conn.on_commit(cairn_db::admission_hint::evidence_changed);
    Ok(ClaimReturn::Restored)
}

async fn overtaken_conn(
    recipients: &dyn RecipientHost,
    conn: &cairn_db::storage::TrackedConnection,
    hold: &ProviderLimitHold,
    launch_turn: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM jobs j JOIN turns head ON head.id=j.current_turn_id
               JOIN turns launch ON launch.id=?2
              WHERE j.id=?1 AND head.id<>launch.id AND (?3 IS NULL OR head.id<>?3)
                AND CASE WHEN head.session_id=launch.session_id
                      THEN head.sequence>launch.sequence
                      ELSE head.created_at>=launch.created_at END",
            params![hold.job_id.as_str(), launch_turn, hold.turn_id.as_deref()],
        )
        .await?;
    let newer_head = rows.next().await?.is_some();
    drop(rows);
    Ok(newer_head || recipients.job_is_fenced(conn, &hold.job_id).await?)
}

async fn return_claim_conn(
    recipients: &dyn RecipientHost,
    conn: &cairn_db::storage::TrackedConnection,
    hold: &ProviderLimitHold,
    launch_turn: &str,
    now: i64,
    rollback: &Rollback,
) -> DbResult<ClaimReturn> {
    if overtaken_conn(recipients, conn, hold, launch_turn).await? {
        return Ok(ClaimReturn::Superseded);
    }
    if job_ineligible_conn(conn, &hold.job_id).await? {
        return Ok(ClaimReturn::NotRestored(JOB_ENDED));
    }
    match hold.kind {
        HoldKind::Resume => {
            restore_resume_claim_inner(recipients, conn, &hold.id, now, rollback).await
        }
        HoldKind::Yield => restore_yield_claim_conn(conn, hold, launch_turn, now, rollback).await,
        HoldKind::Launch => {
            if !return_cold_job_conn(conn, &hold.job_id, now).await? {
                return Ok(ClaimReturn::NotRestored(JOB_ENDED));
            }
            reactivate_hold_conn(conn, &hold.id, now, rollback).await?;
            Ok(ClaimReturn::Restored)
        }
    }
}

#[doc(hidden)]
pub async fn restore_provider_hold_after_admission_failure(
    db: &LocalDb,
    recipients: Arc<dyn RecipientHost>,
    successor: &str,
    now: i64,
    error: &str,
) -> Result<bool, String> {
    // WHY: The caller's launch lock prevents a successor from launching during restore.
    let turn_id = successor.to_string();
    let rollback = Rollback::Failed(error.to_owned());
    let returned = db
        .write(move |conn| {
            let (turn_id, rollback) = (turn_id.clone(), rollback.clone());
            let recipients = recipients.clone();
            Box::pin(async move {
                if let Some(hold) = launching_hold_conn(conn, &turn_id).await? {
                    let returned =
                        return_claim_conn(&*recipients, conn, &hold, &turn_id, now, &rollback)
                            .await?;
                    return Ok(Some((hold.id, returned)));
                }
                // WHY: a failed cold start is recorded by its caller unless newer work owns the job.
                match launching_cold_hold_conn(conn, &turn_id).await? {
                    Some(hold) if overtaken_conn(&*recipients, conn, &hold, &turn_id).await? => {
                        Ok(Some((hold.id, ClaimReturn::Superseded)))
                    }
                    _ => Ok(None),
                }
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    match returned {
        None => claim_rests_on_sign_ins(db, successor).await,
        Some((_, ClaimReturn::Restored | ClaimReturn::Superseded)) => Ok(true),
        Some((hold_id, ClaimReturn::NotRestored(why))) => {
            log::error!(
                "hold {hold_id} could not be restored after turn {successor} failed to start: {why}"
            );
            Ok(false)
        }
    }
}

async fn launching_hold_conn(
    conn: &cairn_db::storage::TrackedConnection,
    successor: &str,
) -> DbResult<Option<ProviderLimitHold>> {
    let mut rows = conn
        .query(
            "SELECT h.id FROM provider_limit_holds h
         JOIN turns t ON t.job_id=h.job_id AND (t.predecessor_id=h.turn_id OR
           (h.kind='resume' AND t.id=h.turn_id AND EXISTS (
             SELECT 1 FROM agent_waits aw WHERE aw.job_id=h.job_id AND aw.successor_turn_id=t.id
               AND aw.id=json_extract(h.resume_json,'$.durable_wait'))))
         WHERE t.id=?1 AND h.state='resolved'
           AND ((h.kind='yield' AND t.start_reason='wait_resolved') OR h.kind='resume')
           AND (t.state='pending' OR (t.state='cancelled' AND t.end_reason='launch_refused'))
         ORDER BY h.created_at DESC LIMIT 1",
            (successor,),
        )
        .await?;
    let id = rows.next().await?.map(|row| row.text(0)).transpose()?;
    drop(rows);
    match id {
        Some(id) => load_conn(conn, &id).await,
        None => Ok(None),
    }
}

async fn launching_cold_hold_conn(
    conn: &cairn_db::storage::TrackedConnection,
    turn_id: &str,
) -> DbResult<Option<ProviderLimitHold>> {
    let mut rows = conn
        .query(
            "SELECT h.id FROM provider_limit_holds h JOIN turns t ON t.job_id=h.job_id
              WHERE t.id=?1 AND h.kind='launch' AND h.state='resolved'
                AND t.start_reason='initial' AND t.state='pending' AND t.started_at IS NULL
                AND h.resolved_at<=t.created_at
                AND NOT EXISTS (SELECT 1 FROM provider_limit_holds later
                     WHERE later.job_id=h.job_id AND later.id<>h.id
                       AND (later.state='active' OR later.created_at>h.created_at))
              ORDER BY h.created_at DESC LIMIT 1",
            (turn_id,),
        )
        .await?;
    let id = rows.next().await?.map(|row| row.text(0)).transpose()?;
    drop(rows);
    match id {
        Some(id) => load_conn(conn, &id).await,
        None => Ok(None),
    }
}

#[doc(hidden)]
pub async fn rest_claim_on_sign_ins(
    db: &LocalDb,
    recipients: Arc<dyn RecipientHost>,
    job_id: &str,
    launch: RefusedLaunch<'_>,
    wait: &CapacityRefusal,
    login_account: Option<&str>,
    now: i64,
) -> Result<Option<ClaimReturn>, String> {
    let (job_id, run_id, turn_id) = (
        job_id.to_string(),
        launch.run_id.to_string(),
        launch.turn_id.to_string(),
    );
    let rollback = Rollback::SignIn {
        wait: wait.clone(),
        account: login_account.map(str::to_string),
    };
    db.write(move |conn| {
        let (job_id, run_id, turn_id) = (job_id.clone(), run_id.clone(), turn_id.clone());
        let (rollback, recipients) = (rollback.clone(), recipients.clone());
        Box::pin(async move {
            let hold = match launching_hold_conn(conn, &turn_id).await? {
                Some(hold) => hold,
                None => match launching_cold_hold_conn(conn, &turn_id).await? {
                    Some(hold) => hold,
                    None => return Ok(None),
                },
            };
            let returned =
                return_claim_conn(&*recipients, conn, &hold, &turn_id, now, &rollback).await?;
            if hold.kind == HoldKind::Launch && returned == ClaimReturn::Restored {
                record_supply_held_start_conn(
                    conn,
                    &job_id,
                    Some(RefusedLaunch {
                        run_id: &run_id,
                        turn_id: &turn_id,
                    }),
                    &hold.id,
                    rollback.reason(),
                    now,
                )
                .await?;
            }
            Ok(Some(returned))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn return_cold_job_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    now: i64,
) -> DbResult<bool> {
    let changed = conn
        .execute(
            "UPDATE jobs SET status='pending', updated_at=?2
              WHERE id=?1 AND status IN ('pending','running')",
            params![job_id, now],
        )
        .await?;
    if changed > 0 {
        let _ = cairn_db::stored_status::notifications::job_status_written(conn, job_id, "pending")
            .await?;
    }
    Ok(changed > 0)
}

// WHY: a claim put back as a sign-in wait is already whole, so the failed start that follows has
// nothing of it left to restore and must not record its turn as failed work.
async fn claim_rests_on_sign_ins(db: &LocalDb, turn_id: &str) -> Result<bool, String> {
    db.query_opt_i64(
        "SELECT 1 FROM turns t JOIN jobs j ON j.id=t.job_id
           JOIN provider_limit_holds h ON h.job_id=j.id AND h.turn_id=j.current_turn_id
          WHERE t.id=?1 AND h.state='active' AND h.kind IN ('yield','resume')
            AND h.subject LIKE 'sign\\_ins\\_unavailable:%' ESCAPE '\\'
            AND ((t.state='cancelled' AND t.end_reason='launch_refused' AND t.id<>j.current_turn_id)
              OR (t.state='pending' AND t.id=j.current_turn_id AND EXISTS (
                   SELECT 1 FROM agent_waits aw WHERE aw.successor_turn_id=t.id
                     AND aw.id=json_extract(h.resume_json,'$.durable_wait'))))
          LIMIT 1",
        (turn_id.to_string(),),
    )
    .await
    .map(|row| row.is_some())
    .map_err(|error| error.to_string())
}

pub async fn continued_login_account(
    db: &LocalDb,
    job_id: &str,
    resolving_hold: Option<&str>,
) -> Result<Option<String>, String> {
    db.query_opt_text(
        "SELECT login_account_id FROM provider_limit_holds
          WHERE job_id=?1 AND login_account_id IS NOT NULL
            AND CASE WHEN ?2 IS NULL THEN state='active' ELSE id=?2 END
          ORDER BY created_at DESC LIMIT 1",
        params![job_id.to_string(), resolving_hold.map(str::to_string)],
    )
    .await
    .map_err(|error| error.to_string())
}

#[doc(hidden)]
pub async fn launch_login_account(db: &LocalDb, job_id: &str) -> Result<Option<String>, String> {
    db.query_opt_text(
        "SELECT h.login_account_id FROM provider_limit_holds h
          WHERE h.job_id=?1 AND h.kind='launch' AND h.state IN ('active','resolved')
            AND h.login_account_id IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM provider_limit_holds later
                 WHERE later.job_id=h.job_id AND later.created_at>h.created_at)
            AND NOT EXISTS (SELECT 1 FROM runs r
                 WHERE r.job_id=h.job_id AND r.started_at>=h.created_at)
          ORDER BY h.created_at DESC LIMIT 1",
        (job_id.to_string(),),
    )
    .await
    .map_err(|error| error.to_string())
}

const CUT_CLAIM: &str = "Cairn restarted before this held work was launched";

pub async fn restore_cut_claim_conn(
    recipients: &dyn RecipientHost,
    conn: &cairn_db::storage::TrackedConnection,
    hold_id: &str,
    job_id: &str,
    now: i64,
) -> DbResult<bool> {
    let Some(hold) = load_conn(conn, hold_id).await? else {
        return Ok(false);
    };
    if hold.state != "resolved" {
        return Ok(false);
    }
    let rollback = Rollback::Failed(CUT_CLAIM.to_string());
    let returned = match hold.kind {
        HoldKind::Resume => {
            restore_resume_claim_inner(recipients, conn, hold_id, now, &rollback).await?
        }
        HoldKind::Yield => {
            let Some(successor) = cairn_db::storage::query_opt_text_conn(
                conn,
                "SELECT current_turn_id FROM jobs WHERE id=?1",
                params![job_id],
            )
            .await?
            else {
                return Ok(false);
            };
            restore_yield_claim_conn(conn, &hold, &successor, now, &rollback).await?
        }
        HoldKind::Launch => {
            if job_ineligible_conn(conn, job_id).await? {
                return Ok(false);
            }
            reactivate_hold_conn(conn, hold_id, now, &rollback).await?;
            return_cold_job_conn(conn, job_id, now).await?;
            ClaimReturn::Restored
        }
    };
    Ok(returned == ClaimReturn::Restored)
}
