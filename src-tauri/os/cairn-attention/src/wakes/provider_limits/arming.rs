use super::*;
use cairn_common::ids;
use cairn_db::storage::{DbError, DbResult, LocalDb, QueryConn, RowExt};
use cairn_db::turso::params;

pub async fn arm_supply_hold(
    db: &LocalDb,
    refused: SupplyRefusal,
) -> Result<ProviderLimitHold, String> {
    arm_job_hold(db, refused, None, None, None).await
}

pub async fn arm_supply_resume_hold(
    db: &LocalDb,
    refused: SupplyRefusal,
    resume_json: String,
) -> Result<ProviderLimitHold, String> {
    arm_job_hold(db, refused, None, Some(resume_json), None).await
}

#[doc(hidden)]
pub async fn arm_operator_supply_hold(
    db: &LocalDb,
    refused: SupplyRefusal,
    resume_json: Option<String>,
) -> Result<ProviderLimitHold, String> {
    arm_job_hold(
        db,
        refused,
        None,
        resume_json,
        Some(RESUME_GATE_LAUNCH_FAILED),
    )
    .await
}

pub async fn arm_refused_launch(
    db: &LocalDb,
    refused: SupplyRefusal,
    resume_json: Option<String>,
    login_account: Option<String>,
) -> Result<ProviderLimitHold, String> {
    check_supply_refusal(&refused)?;
    db.write(move |conn| {
        let (r, resume_json, account) =
            (refused.clone(), resume_json.clone(), login_account.clone());
        Box::pin(async move {
            let armed = arm_job_hold_conn(conn, &r, None, resume_json.as_deref(), None).await?;
            conn.execute(
                "UPDATE provider_limit_holds SET login_account_id=COALESCE(?2,login_account_id)
                  WHERE id=?1",
                params![armed.id.as_str(), account.as_deref()],
            )
            .await?;
            Ok(armed)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

fn check_supply_refusal(refused: &SupplyRefusal) -> Result<(), String> {
    if !refused.kind.is_supply() {
        return Err("a supply hold is a launch or a resume".into());
    }
    if refused.kind == HoldKind::Resume && refused.turn_id.is_none() {
        return Err("a resume hold owns the head it rests on".into());
    }
    Ok(())
}

pub(super) async fn arm_job_hold(
    db: &LocalDb,
    refused: SupplyRefusal,
    boundary: Option<&'static str>,
    resume_json: Option<String>,
    resume_gate: Option<&'static str>,
) -> Result<ProviderLimitHold, String> {
    check_supply_refusal(&refused)?;
    db.write(move |conn| {
        let r = refused.clone();
        let resume_json = resume_json.clone();
        Box::pin(async move {
            arm_job_hold_conn(conn, &r, boundary, resume_json.as_deref(), resume_gate).await
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn arm_job_hold_conn(
    conn: &cairn_db::storage::TrackedConnection,
    r: &SupplyRefusal,
    boundary: Option<&'static str>,
    resume_json: Option<&str>,
    resume_gate: Option<&'static str>,
) -> DbResult<ProviderLimitHold> {
    let source = boundary.unwrap_or(if r.refusal.retry_at.is_some() {
        "supply_reset"
    } else {
        "recheck"
    });
    let mut rows = conn
        .query(
            "SELECT id, kind FROM provider_limit_holds WHERE job_id=?1 AND state='active'",
            (r.job_id.as_str(),),
        )
        .await?;
    let existing = match rows.next().await? {
        Some(row) => Some((row.text(0)?, row.text(1)?)),
        None => None,
    };
    drop(rows);
    let same = existing
        .as_ref()
        .filter(|(_, kind)| kind == r.kind.as_str())
        .map(|(id, _)| id.clone());
    if let (Some((id, _)), None) = (&existing, &same) {
        set_state_conn(conn, id, "superseded", r.now).await?;
    }
    let id = match same {
        Some(id) => {
            conn.execute(
                "UPDATE provider_limit_holds SET
                           run_id=COALESCE(?2, run_id), turn_id=COALESCE(?3, turn_id), backend=?4,
                           retry_not_before=?5, boundary_source=?6, boundary_account_id=?7,
                           observed_text=?8, observed_count=observed_count+1, updated_at=?9,
                           subject=?10
                         WHERE id=?1 AND state='active'",
                params![
                    id.as_str(),
                    r.run_id.as_deref(),
                    r.turn_id.as_deref(),
                    r.backend.as_str(),
                    r.refusal.retry_at,
                    source,
                    r.refusal.retry_account.as_deref(),
                    r.refusal.reason.as_str(),
                    r.now,
                    r.refusal.subject.as_str()
                ],
            )
            .await?;
            id
        }
        None => {
            let id = ids::mint_child(&r.job_id);
            conn.execute(
                        "INSERT INTO provider_limit_holds
                         (id,job_id,run_id,turn_id,backend,retry_not_before,boundary_source,boundary_account_id,observed_text,created_at,updated_at,kind,subject)
                         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?10,?11,?12)",
                        params![id.as_str(), r.job_id.as_str(), r.run_id.as_deref(), r.turn_id.as_deref(),
                            r.backend.as_str(), r.refusal.retry_at, source, r.refusal.retry_account.as_deref(),
                            r.refusal.reason.as_str(), r.now, r.kind.as_str(), r.refusal.subject.as_str()],
                    )
                    .await?;
            id
        }
    };
    conn.execute(
        "UPDATE provider_limit_holds SET resume_json=COALESCE(?2,resume_json),
                   resume_gate=COALESCE(?3,resume_gate),
                   login_account_id=COALESCE(login_account_id,
                     (SELECT earlier.login_account_id FROM provider_limit_holds earlier WHERE earlier.id=?4))
          WHERE id=?1",
        params![
            id.as_str(),
            resume_json,
            resume_gate,
            existing.as_ref().map(|(earlier, _)| earlier.as_str())
        ],
    )
    .await?;
    // WHY: a login that cannot be read says nothing about the route, so the launch keeps its choice.
    let keeps_route = resume_gate
        .or_else(|| sign_in_wait_model_ref(&r.refusal.subject).map(|_| SIGN_INS_SUBJECT_PREFIX));
    if r.kind == HoldKind::Launch && boundary.is_none() {
        conn.execute(
                    "UPDATE jobs SET
                       model = CASE WHEN ?3 IS NULL AND selection IS NOT NULL
                                     AND COALESCE(json_extract(selection, '$.requirement.source.kind'), '') <> 'pinned'
                                    THEN NULL ELSE model END,
                       selection = CASE WHEN ?3 IS NULL THEN NULL ELSE selection END,
                       status = 'pending', updated_at = ?2
                     WHERE id = ?1 AND status IN ('pending', 'running')",
                    params![r.job_id.as_str(), r.now, keeps_route],
                )
                .await?;
    }
    if r.kind == HoldKind::Launch && boundary.is_some() {
        conn.execute("UPDATE jobs SET status='pending',updated_at=?2 WHERE id=?1 AND status IN ('pending','running')", params![r.job_id.as_str(),r.now]).await?;
    }
    let armed = load_conn(conn, &id)
        .await?
        .ok_or_else(|| DbError::internal("armed hold disappeared".to_string()))?;
    store_active_standing(conn, &armed).await?;
    Ok(armed)
}

pub async fn arm_queue_hold(
    db: &LocalDb,
    job_id: &str,
    kind: HoldKind,
    resume_json: Option<String>,
    now: i64,
) -> Result<ProviderLimitHold, String> {
    let (backend, run_id, turn_id) = queued_job(db, job_id).await?;
    if kind == HoldKind::Yield {
        return arm_queue_yield(db, job_id, backend, run_id, turn_id, resume_json, now).await;
    }
    arm_job_hold(
        db,
        queue_refusal(job_id, kind, backend, run_id, turn_id, now),
        Some("queue"),
        resume_json,
        None,
    )
    .await
}

async fn queued_job(
    db: &LocalDb,
    job_id: &str,
) -> Result<(String, Option<String>, Option<String>), String> {
    db.query_opt(
        concat!(
            "SELECT COALESCE(s.backend, 'claude'),
                    COALESCE((SELECT run_id FROM turns WHERE id = j.current_turn_id),
                             (SELECT r.id FROM runs r WHERE r.job_id = j.id AND NOT ",
            cairn_db::primer_run_sql!("r"),
            "
                               ORDER BY r.created_at DESC LIMIT 1)),
                    j.current_turn_id
               FROM jobs j LEFT JOIN sessions s ON s.id = j.current_session_id
              WHERE j.id = ?1"
        ),
        (job_id.to_string(),),
        |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
    )
    .await
    .map_err(|error| error.to_string())?
    .ok_or_else(|| "held job disappeared".to_string())
}

fn queue_refusal(
    job_id: &str,
    kind: HoldKind,
    backend: String,
    run_id: Option<String>,
    turn_id: Option<String>,
    now: i64,
) -> SupplyRefusal {
    SupplyRefusal {
        job_id: job_id.to_string(),
        kind,
        backend,
        run_id,
        turn_id: turn_id.filter(|_| kind == HoldKind::Resume),
        refusal: CapacityRefusal {
            subject: "queue".to_string(),
            reason: QUEUED.to_string(),
            retry_at: None,
            retry_account: None,
        },
        now,
    }
}

// WHY: the hold owns the continuation from the commit that settles its turn. Settled separately, the
// hold could name a turn that can never run, or leave one that nothing will start.
pub async fn arm_queue_resume(
    db: &LocalDb,
    job_id: &str,
    resume_json: String,
    unstarted_turn: Option<String>,
    now: i64,
) -> Result<ProviderLimitHold, String> {
    let (backend, run_id, turn_id) = queued_job(db, job_id).await?;
    let refused = queue_refusal(job_id, HoldKind::Resume, backend, run_id, turn_id, now);
    check_supply_refusal(&refused)?;
    db.write(move |conn| {
        let (refused, resume_json, unstarted_turn) =
            (refused.clone(), resume_json.clone(), unstarted_turn.clone());
        Box::pin(async move {
            let armed =
                arm_job_hold_conn(conn, &refused, Some("queue"), Some(&resume_json), None).await?;
            if let Some(turn_id) = unstarted_turn {
                settle_unstarted_turn_conn(conn, &refused.job_id, &turn_id, now).await?;
            }
            Ok(armed)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(super) async fn settle_unstarted_turn_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    turn_id: &str,
    now: i64,
) -> DbResult<()> {
    let settled = conn
        .execute(
            "UPDATE turns SET state='cancelled', end_reason='launch_refused', ended_at=?3, updated_at=?3
              WHERE id=?2 AND job_id=?1 AND state='pending' AND run_id IS NULL",
            params![job_id, turn_id, now],
        )
        .await?;
    if settled == 0 {
        return Ok(());
    }
    crate::push::revert_turn_deliveries_conn(conn, turn_id, crate::push::TurnDelivery::NeverSent)
        .await?;
    let _ = cairn_db::stored_status::notifications::turn_state_written(
        conn,
        turn_id,
        cairn_db::stored_status::notifications::FailureOwner::Operator,
    )
    .await?;
    let _ = cairn_db::stored_status::jobs::set_head_turn_at(
        conn,
        turn_id,
        cairn_db::stored_status::jobs::HeadTurn::Idle,
        now,
    )
    .await?;
    conn.on_commit(cairn_db::admission_hint::evidence_changed);
    Ok(())
}

// WHY: a turn the hold carries can still be pending, when an earlier build saved the hold or the
// claim came before the launch's caller settled it. The release starts a turn of its own.
pub(super) async fn settle_saved_turn_conn(
    conn: &cairn_db::storage::TrackedConnection,
    hold: &ProviderLimitHold,
    now: i64,
) -> DbResult<()> {
    let carried = hold
        .resume_json
        .as_deref()
        .map(cairn_db::held_continuation::carried_turns)
        .unwrap_or_default();
    for turn_id in carried {
        settle_unstarted_turn_conn(conn, &hold.job_id, &turn_id, now).await?;
    }
    Ok(())
}

// WHY: a launch that ends in a hold returns an error, so only the hold tells its caller that the
// continuation was saved rather than refused.
pub async fn saved_continuation(
    db: &LocalDb,
    job_id: &str,
    turn_id: &str,
    now: i64,
) -> Result<bool, String> {
    let (job_id, turn_id) = (job_id.to_string(), turn_id.to_string());
    db.write(move |conn| {
        let (job_id, turn_id) = (job_id.clone(), turn_id.clone());
        Box::pin(async move {
            let waiting = conn
                .query_first_row(
                    "SELECT 1 FROM provider_limit_holds
                      WHERE job_id=?1 AND turn_id=?2 AND state='active' AND kind='resume'
                        AND resume_json IS NOT NULL",
                    params![job_id.as_str(), turn_id.as_str()],
                )
                .await?
                .is_some();
            if waiting {
                settle_unstarted_turn_conn(conn, &job_id, &turn_id, now).await?;
                return Ok(true);
            }
            // WHY: the hold can be claimed, or taken by a message, before the launch's caller asks.
            // It still took the continuation, and a caller told otherwise would queue a second copy.
            let settled = conn
                .query_first_row(
                    "SELECT 1 FROM turns WHERE id=?1 AND state='cancelled'",
                    params![turn_id.as_str()],
                )
                .await?
                .is_some();
            Ok(settled
                && cairn_db::held_continuation::hold_carrying_conn(conn, &turn_id)
                    .await?
                    .is_some())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

// WHY: only a hold saved under the wait's own id resumes the wait. Any other hold leaves the wait
// its pending turn and its own retries, which end visibly and keep the result.
pub async fn wait_is_held(
    db: &LocalDb,
    job_id: &str,
    wait_id: &str,
    releasing_hold: Option<&str>,
) -> Result<bool, String> {
    db.query_opt_i64(
        "SELECT 1 FROM provider_limit_holds
          WHERE job_id=?1 AND state='active' AND kind='resume'
            AND json_extract(resume_json,'$.durable_wait')=?2 AND id IS NOT ?3",
        params![job_id, wait_id, releasing_hold],
    )
    .await
    .map(|held| held.is_some())
    .map_err(|error| error.to_string())
}

pub(super) async fn arm_queue_yield(
    db: &LocalDb,
    job_id: &str,
    backend: String,
    run_id: Option<String>,
    turn_id: Option<String>,
    seat_epoch: Option<String>,
    now: i64,
) -> Result<ProviderLimitHold, String> {
    let (Some(run_id), Some(turn_id)) = (run_id, turn_id) else {
        return Err("a queue yield owns the running head of a run".into());
    };
    let job = job_id.to_string();
    db.write(move |conn| {
        let (job, backend, run_id, turn_id) =
            (job.clone(), backend.clone(), run_id.clone(), turn_id.clone());
        let seat_epoch = seat_epoch.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id FROM provider_limit_holds WHERE job_id=?1 AND state='active'",
                    (job.as_str(),),
                )
                .await?;
            let existing = rows.next().await?.map(|row| row.text(0)).transpose()?;
            drop(rows);
            let id = match existing {
                Some(id) => id,
                None => {
                    let id = ids::mint_child(&job);
                    let armed = conn
                        .execute(
                            "INSERT INTO provider_limit_holds
                             (id,job_id,run_id,turn_id,backend,boundary_source,observed_text,created_at,updated_at,kind,subject)
                             SELECT ?1,?2,?3,?4,?5,'queue',?6,?7,?7,'yield',?8
                              WHERE EXISTS (SELECT 1 FROM jobs j JOIN turns t ON t.id=j.current_turn_id
                                             WHERE j.id=?2 AND t.id=?4 AND t.state='running')",
                            params![id.as_str(), job.as_str(), run_id.as_str(), turn_id.as_str(),
                                backend.as_str(), QUEUED, now, seat_epoch.as_deref()],
                        )
                        .await?;
                    if armed == 0 {
                        return Err(DbError::internal(
                            "a queue yield owns a running head, and this job's head is not running"
                                .to_string(),
                        ));
                    }
                    id
                }
            };
            let _ = &job;
            let armed = load_conn(conn, &id)
                .await?
                .ok_or_else(|| DbError::internal("armed hold disappeared".to_string()))?;
            store_active_standing(conn, &armed).await?;
            Ok(armed)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn record_supply_held_start_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job: &str,
    launch: Option<RefusedLaunch<'_>>,
    hold_id: &str,
    error: &str,
    now: i64,
) -> DbResult<String> {
    let latest = match launch {
        Some(launch) => {
            conn.execute(
                "UPDATE runs SET status='crashed', exit_reason=?2, error_message=?3,
                   exited_at=COALESCE(exited_at, ?4), updated_at=?4
                 WHERE id=?1 AND status IN ('starting', 'live')
                   AND NOT EXISTS (SELECT 1 FROM turns WHERE run_id=?1 AND id<>?5
                                     AND state IN ('pending', 'running'))",
                params![
                    launch.run_id,
                    SUPPLY_HELD_EXIT_REASON,
                    error,
                    now,
                    launch.turn_id
                ],
            )
            .await?;
            None
        }
        None => {
            let mut rows = conn
                .query(
                    concat!(
                        "SELECT r.id FROM runs r WHERE r.job_id=?1 AND NOT ",
                        cairn_db::primer_run_sql!("r"),
                        " ORDER BY r.created_at DESC, r.rowid DESC LIMIT 1"
                    ),
                    (job,),
                )
                .await?;
            let latest = rows.next().await?.map(|row| row.text(0)).transpose()?;
            drop(rows);
            Some(latest)
        }
    };
    let run_id = match (launch, latest) {
        (Some(launch), _) => launch.run_id.to_string(),
        (None, Some(Some(run_id))) => {
            conn.execute(
                "UPDATE runs SET status='crashed', exit_reason=?2, error_message=?3,
                   exited_at=COALESCE(exited_at, ?4), updated_at=?4
                 WHERE id=?1 AND status IN ('starting', 'live', 'crashed')",
                params![run_id.as_str(), SUPPLY_HELD_EXIT_REASON, error, now],
            )
            .await?;
            run_id
        }
        (None, _) => {
            let run_id = ids::mint_child(job);
            conn.execute(
                "INSERT INTO runs (id, job_id, status, error_message, exit_reason, created_at, updated_at, start_mode)
                 VALUES (?1, ?2, 'crashed', ?3, ?4, ?5, ?5, 'fresh')",
                params![run_id.as_str(), job, error, SUPPLY_HELD_EXIT_REASON, now],
            )
            .await?;
            run_id
        }
    };
    let mut cancelled = conn
        .query(
            "UPDATE turns SET state='cancelled', end_reason='launch_refused', failure_reason=?3,
                    ended_at=?2, updated_at=?2
             WHERE job_id=?1
               AND (state='pending' OR (state='running' AND start_reason='retry'))
               AND CASE WHEN ?4 IS NULL THEN id=(SELECT current_turn_id FROM jobs WHERE id=?1)
                        ELSE id=?4 AND run_id=?5 END
             RETURNING id",
            params![
                job,
                now,
                error,
                launch.map(|launch| launch.turn_id),
                launch.map(|launch| launch.run_id)
            ],
        )
        .await?;
    let cancelled_turn = match cancelled.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    };
    drop(cancelled);
    if let Some(turn_id) = cancelled_turn {
        crate::push::revert_turn_deliveries_conn(
            conn,
            &turn_id,
            crate::push::TurnDelivery::Unknown,
        )
        .await?;
        let _ = cairn_db::stored_status::notifications::turn_state_written(
            conn,
            &turn_id,
            cairn_db::stored_status::notifications::FailureOwner::Operator,
        )
        .await?;
        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
            conn,
            &turn_id,
            cairn_db::stored_status::jobs::HeadTurn::Idle,
            now,
        )
        .await?;
    }
    conn.on_commit(cairn_db::admission_hint::evidence_changed);
    conn.execute(
        "UPDATE provider_limit_holds SET run_id=COALESCE(run_id, ?2) WHERE id=?1",
        params![hold_id, run_id.as_str()],
    )
    .await?;
    Ok(run_id)
}

#[doc(hidden)]
pub async fn rearm(
    db: &LocalDb,
    hold: &ProviderLimitHold,
    at: Option<i64>,
    account: Option<String>,
    reason: Option<String>,
    now: i64,
) -> Result<(), String> {
    log::info!(
        "{} hold {} came due with nothing able to serve it; re-armed to {at:?}",
        hold.kind.as_str(),
        hold.id
    );
    let id = hold.id.clone();
    let supply = hold.kind.is_supply();
    let queue_held = hold.is_queue_held();
    db.write(move |conn| {
        let id = id.clone();
        let account = account.clone();
        let reason = reason.clone();
        Box::pin(async move {
            let source = if !supply && !queue_held {
                None
            } else if at.is_some() {
                Some("supply_reset")
            } else {
                Some("recheck")
            };
            let rows = conn
                .query(
                    "UPDATE provider_limit_holds SET retry_not_before=?1, boundary_account_id=?2,
                       boundary_source=COALESCE(?5, boundary_source),
                       observed_text=COALESCE(?6, observed_text), updated_at=?3
                     WHERE id=?4 AND state='active'
                     RETURNING job_id, boundary_source, retry_not_before, resume_gate",
                    params![at, account, now, id.as_str(), source, reason],
                )
                .await?;
            store_returned_standing(conn, rows).await
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[doc(hidden)]
pub async fn hold_on_queue(
    db: &LocalDb,
    hold: &ProviderLimitHold,
    reason: &str,
    now: i64,
) -> Result<(), String> {
    if hold.is_queue_held() && hold.observed_text.as_deref() == Some(reason) {
        return Ok(());
    }
    let (id, job_id, reason) = (hold.id.clone(), hold.job_id.clone(), reason.to_string());
    db.write(move |conn| {
        let (id, job_id, reason) = (id.clone(), job_id.clone(), reason.clone());
        Box::pin(async move {
            let queued = conn
                .execute(
                    "UPDATE provider_limit_holds SET boundary_source='queue', retry_not_before=NULL,
                       boundary_account_id=NULL, observed_text=?2, updated_at=?3
                     WHERE id=?1 AND state='active'",
                    params![id.as_str(), reason.as_str(), now],
                )
                .await?;
            if queued > 0 {
                use cairn_db::stored_status::jobs::{set_hold_standing, HoldStanding};
                let _ = set_hold_standing(conn, &job_id, HoldStanding::Queue).await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}
