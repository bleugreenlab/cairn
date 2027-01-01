use super::*;
use crate::attention_host::CoreRecipients;
use crate::execution::jobs::ResumeContext;
use std::sync::Arc;

pub async fn resume_queue_held(orch: &Orchestrator, execution_id: &str) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .map_err(|error| error.to_string())?;
    let columns = qualified_columns("h");
    let held = db
        .query_all(
            format!(
                "SELECT {columns} FROM provider_limit_holds h JOIN jobs j ON j.id = h.job_id
                  WHERE j.execution_id = ?1 AND h.state = 'active' AND h.boundary_source = 'queue'
                  ORDER BY h.created_at, h.id"
            ),
            (execution_id.to_string(),),
            from_row,
        )
        .await
        .map_err(|error| error.to_string())?;
    let now = orch.services.clock.now();
    for hold in held {
        if hold.kind == HoldKind::Yield {
            let (_queue, boundary) =
                crate::execution::queue::displacement_boundary(orch, execution_id).await?;
            if boundary.is_none() {
                let hold_id = hold.id.clone();
                db.write(move |conn| {
                    let hold_id = hold_id.clone();
                    Box::pin(async move {
                        let mut live = conn.query(
                            "SELECT 1 FROM provider_limit_holds h JOIN turns t ON t.id=h.turn_id
                             JOIN jobs j ON j.id=h.job_id AND j.current_turn_id=t.id
                             WHERE h.id=?1 AND h.state='active' AND t.state='running'",
                            [hold_id.as_str()],
                        ).await?;
                        let still_running = live.next().await?.is_some();
                        drop(live);
                        if still_running {
                            set_state_conn(conn, &hold_id, "superseded", now).await?;
                        }
                        Ok(())
                    })
                })
                .await
                .map_err(|error| error.to_string())?;
            }
        }
        if let Err(error) = resolve(orch, &hold, now, Trigger::Queue).await {
            log::warn!("Queue hold {} could not release: {error}", hold.id);
        }
    }
    Ok(())
}

pub async fn recover_held_work(orch: &Orchestrator, now: i64) -> Result<(), String> {
    for db in orch.db.all_dbs().await {
        recover_claims_cut_by_restart(orch, &db, now).await?;
        recover_undriven_resumes(orch, &db, now).await?;
        supersede_orphaned_provider_limit_holds(&db, now).await?;
    }
    release_answered_outage_holds(orch, now).await;
    Ok(())
}

pub async fn release_answered_outage_holds(orch: &Orchestrator, now: i64) -> usize {
    let db = orch.db.local.clone();
    let holds = match load_active_provider_limit_holds(&db).await {
        Ok(holds) => holds,
        Err(error) => {
            log::error!("Failed to load provider-outage holds: {error}");
            return 0;
        }
    };
    let mut released = 0;
    for hold in holds.iter().filter(|hold| hold.is_provider_outage()) {
        let answered = db
            .query_opt_i64(
                "SELECT 1 FROM turns t JOIN sessions s ON s.id = t.session_id
                  WHERE s.backend = ?1 AND t.created_at >= ?2 - 86400
                    AND t.ended_at >= ?2
                    AND (t.state = 'complete'
                         OR (t.state = 'yielded'
                             AND COALESCE(t.yield_reason, '') <> 'provider_limit'))
                  LIMIT 1",
                params![hold.backend.as_str(), hold.created_at],
            )
            .await;
        match answered {
            Ok(Some(_)) => match resolve(orch, hold, now, Trigger::ProviderAnswered).await {
                Ok(true) => released += 1,
                Ok(false) => {}
                Err(error) => log::error!("Outage hold {} could not release: {error}", hold.id),
            },
            Ok(None) => {}
            Err(error) => log::error!(
                "Outage hold {} could not read its provider: {error}",
                hold.id
            ),
        }
    }
    released
}

pub async fn release_holds_on_supply_change(orch: &Orchestrator, now: i64) -> usize {
    let mut held = Vec::new();
    for db in orch.db.all_dbs().await {
        if let Err(error) = supersede_orphaned_provider_limit_holds(&db, now).await {
            log::error!("Failed to retire orphaned provider limit holds: {error}");
        }
        match load_active_provider_limit_holds(&db).await {
            Ok(loaded) => held.extend(loaded.into_iter().filter(|hold| {
                (hold.releasable() || hold.allows_agy_quota_rollover())
                    && !hold.is_queue_held()
                    && !hold.is_provider_outage()
            })),
            Err(error) => log::error!("Failed to load provider limit holds: {error}"),
        }
    }
    held.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
    let mut released = 0;
    for hold in &held {
        match resolve(orch, hold, now, Trigger::SupplyChanged).await {
            Ok(true) => released += 1,
            Ok(false) => {}
            Err(error) => log::error!("Hold {} could not release: {error}", hold.id),
        }
    }
    released
}

pub async fn recover_claims_on_startup(orch: &Orchestrator, now: i64) {
    for db in orch.db.all_dbs().await {
        if let Err(error) = recover_claims_cut_by_restart(orch, &db, now).await {
            log::error!("Failed to recover provider hold claims cut by the restart: {error}");
        }
    }
}

// WHY: only a claim made before this boot is known to have nobody driving it. Without the hold, the
// ordinary restart resume would launch the successor as if a person could answer a prompt.
#[doc(hidden)]
pub async fn recover_claims_cut_by_restart(
    orch: &Orchestrator,
    db: &LocalDb,
    now: i64,
) -> Result<(), String> {
    let candidates = db
        .query_all(
            "SELECT h.id, h.job_id FROM provider_limit_holds h JOIN jobs j ON j.id=h.job_id
               LEFT JOIN turns t ON t.id=j.current_turn_id
              WHERE h.state='resolved' AND h.resolved_at<?1
                AND j.status NOT IN ('complete','failed','cancelled')
                AND NOT EXISTS (SELECT 1 FROM provider_limit_holds other
                     WHERE other.job_id=h.job_id AND other.id<>h.id
                       AND (other.state='active' OR other.created_at>h.created_at))
                AND ((h.kind IN ('yield','resume') AND t.predecessor_id=h.turn_id
                      AND json_extract(h.resume_json,'$.durable_wait') IS NULL
                      AND (t.state='pending' OR (t.state='cancelled' AND t.started_at IS NULL
                           AND t.end_reason IN ('launch_refused','orphaned_pending','host_restart'))))
                  OR (h.kind='launch' AND j.status IN ('pending','running')
                      AND (t.id IS NULL OR (t.start_reason='initial' AND t.started_at IS NULL
                           AND t.state IN ('pending','cancelled')))
                      AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.job_id=h.job_id
                           AND r.created_at>=h.resolved_at
                           AND (r.started_at IS NOT NULL OR r.status IN ('starting','live')))))",
            (orch.boot_at,),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    for (id, job_id) in candidates {
        if !owns_held_job(orch, db, &job_id).await?
            || orch.claimed_launch_run(&job_id).is_some()
            || launch_is_queued(orch, &job_id).await?
        {
            continue;
        }
        let job = job_id.clone();
        let restored = db
            .write(move |conn| {
                let (id, job_id) = (id.clone(), job_id.clone());
                Box::pin(async move {
                    restore_cut_claim_conn(&CoreRecipients, conn, &id, &job_id, now).await
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        if restored {
            crate::execution::advancement::recompute_job(orch, &job)?;
        }
    }
    Ok(())
}

async fn launch_is_queued(orch: &Orchestrator, job_id: &str) -> Result<bool, String> {
    orch.db
        .local
        .query_opt_i64(
            "SELECT 1 FROM prepared_ordinary_launches p
               JOIN runtime_admission_requests r ON r.request_id=p.request_id
              WHERE p.job_id=?1 AND r.state IN ('queued','leased','starting','active') LIMIT 1",
            (job_id.to_string(),),
        )
        .await
        .map(|row| row.is_some())
        .map_err(|error| error.to_string())
}

const FINISHED_QUEUE_WAIT_HOLD: &str = "state='active' AND kind='resume' AND boundary_source='queue'
    AND EXISTS (SELECT 1 FROM agent_waits aw WHERE aw.id=json_extract(provider_limit_holds.resume_json,'$.durable_wait')
      AND (aw.state='cancelled' OR (aw.state='resolved' AND NOT EXISTS (
        SELECT 1 FROM turns wt JOIN jobs wj ON wj.current_turn_id=wt.id
         WHERE wt.id=aw.successor_turn_id AND wj.id=provider_limit_holds.job_id
           AND (wt.state='pending' OR (wt.state='cancelled' AND wt.end_reason='launch_refused'))))))";

#[doc(hidden)]
pub async fn recover_undriven_resumes(
    orch: &Orchestrator,
    db: &LocalDb,
    now: i64,
) -> Result<(), String> {
    let finished = db
        .query_opt_i64(
            format!("SELECT 1 FROM provider_limit_holds WHERE {FINISHED_QUEUE_WAIT_HOLD} LIMIT 1"),
            (),
        )
        .await
        .map_err(|error| error.to_string())?;
    if finished.is_some() {
        retire_holds_where(db, "superseded", FINISHED_QUEUE_WAIT_HOLD, now).await?;
    }
    let candidates = db.query_all(
        "SELECT h.id,h.job_id FROM provider_limit_holds h
           JOIN jobs j ON j.id=h.job_id JOIN turns t ON t.id=j.current_turn_id
          WHERE h.state='resolved' AND h.kind='resume'
            AND ((h.resume_json IS NOT NULL AND h.boundary_source='queue')
                 OR h.boundary_source IN ('supply_reset','recheck'))
            AND NOT EXISTS (SELECT 1 FROM agent_waits aw WHERE aw.id=json_extract(h.resume_json,'$.durable_wait')
              AND (aw.state='cancelled' OR (aw.state='resolved' AND NOT (
                aw.successor_turn_id=t.id AND (t.state='pending' OR (t.state='cancelled' AND t.end_reason='launch_refused'))))))
            AND ((t.id=h.turn_id AND t.state NOT IN ('running','pending'))
              OR ((t.id=h.turn_id OR t.predecessor_id=h.turn_id)
                  AND (t.state='pending' OR (t.state='cancelled' AND t.end_reason='launch_refused'))))",
        (), |row| Ok((row.text(0)?,row.text(1)?)),
    ).await.map_err(|error|error.to_string())?;
    for (id, job_id) in candidates {
        if !owns_held_job(orch, db, &job_id).await? {
            continue;
        }
        let task_orch = orch.clone();
        let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id)
            .await
            .map_err(|error| error.to_string())?;
        tokio::task::spawn_blocking(move || {
            let mutex = task_orch.job_launch_lock(&job_id);
            let _job = mutex
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            cairn_core_base::storage::run_db_blocking(|| async move {
                let head = owning
                    .query_opt(
                        "SELECT t.id,t.state,t.run_id,r.started_at FROM jobs j
                       JOIN turns t ON t.id=j.current_turn_id LEFT JOIN runs r ON r.id=t.run_id
                      WHERE j.id=?1",
                        (job_id.clone(),),
                        |row| {
                            Ok((
                                row.text(0)?,
                                row.text(1)?,
                                row.opt_text(2)?,
                                row.opt_i64(3)?,
                            ))
                        },
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                let Some((turn, state, run, started)) = head else {
                    return Ok(());
                };
                if state == "pending" {
                    if started.is_some()
                        || run.as_deref().is_some_and(|run| {
                            task_orch.process_state.has_process(run).unwrap_or(false)
                        })
                    {
                        return Ok(());
                    }
                    let queued = task_orch
                        .db
                        .local
                        .query_opt_i64(
                            "SELECT 1 FROM prepared_ordinary_launches p
                           JOIN runtime_admission_requests r ON r.request_id=p.request_id
                          WHERE p.job_id=?1 AND p.turn_id=?2
                            AND r.state IN ('queued','leased','starting','active') LIMIT 1",
                            params![job_id, turn],
                        )
                        .await
                        .map_err(|error| error.to_string())?;
                    if queued.is_some() {
                        return Ok(());
                    }
                }
                owning
                    .write(move |conn| {
                        let id = id.clone();
                        Box::pin(async move {
                            restore_resume_claim_conn(&CoreRecipients, conn, &id, now, "Runner recovery found an undriven held continuation without a live or queued launch").await?;
                            Ok(())
                        })
                    })
                    .await
                    .map_err(|error| error.to_string())
            })
        })
        .await
        .map_err(|error| error.to_string())??;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Trigger {
    Timer,
    SupplyChanged,
    Queue,
    ProviderAnswered,
}

impl Trigger {
    fn label(self, hold: &ProviderLimitHold) -> &'static str {
        match self {
            Self::SupplyChanged => "supply_changed",
            Self::Queue => "queue",
            Self::ProviderAnswered => "provider_answered",
            Self::Timer if hold.retry_not_before.is_some() => "reset",
            Self::Timer => "recheck",
        }
    }
}

pub async fn resolve_provider_limit_hold(
    orch: &Orchestrator,
    hold: &ProviderLimitHold,
    now: i64,
) -> Result<bool, String> {
    resolve(orch, hold, now, Trigger::Timer).await
}

pub async fn release_on_supply_change(
    orch: &Orchestrator,
    hold: &ProviderLimitHold,
    now: i64,
) -> Result<bool, String> {
    resolve(orch, hold, now, Trigger::SupplyChanged).await
}

const MAX_CHANGED_HOLD_READS: usize = 4;

// WHY: a message that joins the hold while it is being released leaves it active, and the event that
// asked for this release may not come again, so the release starts over with what the hold now says.
async fn resolve(
    orch: &Orchestrator,
    hold: &ProviderLimitHold,
    now: i64,
    trigger: Trigger,
) -> Result<bool, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &hold.job_id)
        .await
        .map_err(|error| error.to_string())?;
    let mut hold = hold.clone();
    for _ in 0..MAX_CHANGED_HOLD_READS {
        if resolve_as_read(orch, &db, &hold, now, trigger).await? {
            return Ok(true);
        }
        let id = hold.id.clone();
        let current = db
            .read(move |conn| Box::pin(async move { load_conn(conn, &id).await }))
            .await
            .map_err(|error| error.to_string())?;
        match current {
            Some(current)
                if current.state == "active" && current.resume_json != hold.resume_json =>
            {
                hold = current;
            }
            _ => return Ok(false),
        }
    }
    Ok(false)
}

async fn resolve_as_read(
    orch: &Orchestrator,
    db: &LocalDb,
    hold: &ProviderLimitHold,
    now: i64,
    trigger: Trigger,
) -> Result<bool, String> {
    if !owns_held_job(orch, db, &hold.job_id).await? {
        return Ok(false);
    }
    let ready = match trigger {
        Trigger::Timer => hold.due_at(now).is_some(),
        Trigger::SupplyChanged | Trigger::Queue => {
            (hold.releasable() || hold.allows_agy_quota_rollover()) && !hold.is_provider_outage()
        }
        Trigger::ProviderAnswered => hold.is_provider_outage() && hold.state == "active",
    };
    if !ready || hold.launch_backoff_until().is_some_and(|at| at > now) {
        return Ok(false);
    }
    if crate::execution::canonical::job_refusal(db, &hold.job_id).is_some() {
        let id = hold.id.clone();
        db.write(move |conn| {
            let id = id.clone();
            Box::pin(async move { set_state_conn(conn, &id, "superseded", now).await })
        })
        .await
        .map_err(|error| error.to_string())?;
        return Ok(false);
    }
    if hold.kind == HoldKind::Yield
        && hold.is_queue_held()
        && queue_yield_in_handoff(orch, db, hold).await?
    {
        return Ok(false);
    }
    if crate::orchestrator::wakes::recovery_keeps_hold(orch, db, hold).await? {
        return Ok(false);
    }
    if hold.is_provider_outage() {
        if trigger == Trigger::Timer && older_outage_hold(db, hold).await? {
            rearm(db, hold, None, None, None, now).await?;
            return Ok(false);
        }
    } else if !hold_can_launch(orch, db, hold, now).await? {
        return Ok(false);
    }
    if queue_job_refusal(orch, db, &hold.job_id).await?.is_some() {
        hold_on_queue(db, hold, QUEUED, now).await?;
        return Ok(false);
    }
    match hold.kind {
        HoldKind::Yield => resolve_yield(orch, db, hold, now, trigger).await,
        HoldKind::Launch | HoldKind::Resume => {
            resolve_supply_hold(orch, db, hold, now, trigger).await
        }
    }
}

async fn resolve_yield(
    orch: &Orchestrator,
    db: &LocalDb,
    hold: &ProviderLimitHold,
    now: i64,
    trigger: Trigger,
) -> Result<bool, String> {
    let Some((hold, successor, session)) = claim(
        db,
        Arc::new(CoreRecipients),
        &hold.id,
        now,
        trigger != Trigger::Timer,
    )
    .await?
    else {
        return Ok(false);
    };
    let note = if hold.waits_for_sign_ins() {
        "Sign-ins can be read again. Continuing the unfinished work."
    } else if hold.boundary_source == "account_switch" {
        "Continuing the unfinished work on the replacement account."
    } else if trigger == Trigger::Queue {
        "The run queue admits this work again. Continuing the unfinished work."
    } else if trigger == Trigger::SupplyChanged {
        "An account can serve this work again. Continuing the unfinished work."
    } else {
        "The provider usage limit has reset. Continuing the unfinished work."
    };
    if let Some(run_id) = hold.run_id.as_deref() {
        if let Err(error) = crate::messages::transcript::insert_system_message_sync(
            orch,
            run_id,
            Some(&session),
            hold.turn_id.as_deref(),
            note,
            serde_json::json!({
                "provider": hold.backend,
                "kind": "provider_limit_resolved",
                "holdId": hold.id,
                "trigger": trigger.label(&hold),
            }),
        ) {
            log::warn!(
                "Failed to record provider hold resolution {}: {error}",
                hold.id
            );
        }
    }
    let result = crate::execution::jobs::continue_job_impl(
        crate::execution::jobs::WakeCause::System,
        orch,
        &hold.job_id,
        None,
        None,
        Some(ResumeContext {
            preclaimed_successor_turn_id: Some(successor.clone()),
            suppress_user_event: true,
            suppress_self_suspend_note: true,
            unwind_preclaimed_start_as: Some(crate::models::TurnEndReason::LaunchRefused),
            credential_access: Some(crate::credentials::CredentialAccess::NoPrompt),
            login_account: hold.login_account_id.clone(),
            ..Default::default()
        }),
    );
    if let Err(error) = result {
        if saved_continuation(db, &hold.job_id, &successor, now).await? {
            return Ok(false);
        }
        restore_after_launch_failure(db, &hold, &successor, now, &error).await?;
        crate::execution::advancement::recompute_job(orch, &hold.job_id)?;
        return Err(format!("Provider hold {} resume failed: {error}", hold.id));
    }
    Ok(true)
}

async fn resolve_supply_hold(
    orch: &Orchestrator,
    db: &LocalDb,
    hold: &ProviderLimitHold,
    now: i64,
    trigger: Trigger,
) -> Result<bool, String> {
    let mut cause = crate::execution::jobs::WakeCause::System;
    if crate::orchestrator::wakes::delivers_queued(hold) {
        use crate::messages::delivery::HeldDelivery;
        match crate::messages::delivery::held_delivery(db, &hold.job_id) {
            HeldDelivery::Ready(waiting) => cause = waiting,
            HeldDelivery::Nothing => {
                give_up_hold_as_read(db, hold).await?;
                return Ok(false);
            }
            HeldDelivery::Unreadable(error) => {
                rearm(db, hold, None, None, None, now).await?;
                return Err(error);
            }
        }
    }
    if !claim_supply_hold(db, Arc::new(CoreRecipients), hold, now).await? {
        return Ok(false);
    }
    if let Some(run_id) = hold.run_id.as_deref() {
        let note = match trigger {
            _ if hold
                .subject
                .as_deref()
                .is_some_and(|subject| subject.starts_with(THREAD_OWNERSHIP_HOLD_PREFIX)) =>
            {
                "The Codex thread is available to resume."
            }
            _ if hold.waits_for_sign_ins() => {
                "Sign-ins can be read again, so this session resumes now."
            }
            _ if hold.recovers_pooled_session() => {
                "This session lost its shared Codex server and resumes now."
            }
            Trigger::SupplyChanged => "An account can serve this node again, so it resumes now.",
            Trigger::Queue => "The run queue admits this node again, so it resumes now.",
            Trigger::ProviderAnswered => "Its provider answers again, so this node resumes now.",
            Trigger::Timer if hold.is_provider_outage() => {
                "Cairn is trying this node again to see whether its provider answers."
            }
            Trigger::Timer if hold.retry_not_before.is_some() => {
                "The soonest usage reset has passed, so this node resumes now."
            }
            Trigger::Timer => "An account can serve this node again, so it resumes now.",
        };
        if let Err(error) = crate::messages::transcript::insert_system_message_sync(
            orch,
            run_id,
            None,
            hold.turn_id.as_deref(),
            note,
            serde_json::json!({
                "provider": hold.backend,
                "kind": "supply_hold_resolved",
                "holdId": hold.id,
                "holdKind": hold.kind.as_str(),
                "trigger": trigger.label(hold),
            }),
        ) {
            log::warn!(
                "Failed to record supply hold resolution {}: {error}",
                hold.id
            );
        }
    }
    let change = crate::notify::job_db_change_for_id(db, &hold.job_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", change);
    match hold.kind {
        HoldKind::Resume => {
            let resumed = if let Some(resume_json) = hold.resume_json.as_deref() {
                let wait_id = serde_json::from_str::<serde_json::Value>(resume_json)
                    .ok()
                    .and_then(|value| {
                        value
                            .get("durable_wait")
                            .and_then(|id| id.as_str())
                            .map(str::to_owned)
                    });
                if let Some(wait_id) = wait_id {
                    crate::runs::durable_suspend::resume_queue_wait(orch, db, &wait_id, &hold.id)
                        .await
                } else {
                    crate::execution::jobs::resume_held_continuation(
                        orch,
                        &hold.job_id,
                        resume_json,
                        &hold.id,
                        cause,
                    )
                    .map(|_| ())
                }
            } else {
                crate::execution::jobs::continue_job_impl(
                    crate::execution::jobs::WakeCause::System,
                    orch,
                    &hold.job_id,
                    None,
                    None,
                    Some(ResumeContext {
                        resolving_hold_id: Some(hold.id.clone()),
                        credential_access: Some(crate::credentials::CredentialAccess::NoPrompt),
                        suppress_user_event: true,
                        ..Default::default()
                    }),
                )
                .map(|_| ())
            };
            if let Err(error) = resumed {
                let id = hold.id.clone();
                let failure = error.clone();
                db.write(move |conn| {
                    let id = id.clone();
                    let failure = failure.clone();
                    Box::pin(async move {
                        let mut rows = conn
                            .query(
                                "SELECT 1 FROM provider_limit_holds h JOIN jobs j ON j.id=h.job_id
                              WHERE h.id=?1 AND j.current_turn_id=h.turn_id",
                                params![id.as_str()],
                            )
                            .await?;
                        let unchanged = rows.next().await?.is_some();
                        drop(rows);
                        if unchanged {
                            restore_resume_claim_conn(&CoreRecipients, conn, &id, now, &failure)
                                .await?;
                        }
                        Ok(())
                    })
                })
                .await
                .map_err(|restore| {
                    format!("resume failed: {error}; hold restoration failed: {restore}")
                })?;
                return Err(format!(
                    "Held continuation {} could not launch: {error}",
                    hold.id
                ));
            }
            Ok(true)
        }
        _ => {
            let execution = db
                .query_opt(
                    "SELECT execution_id FROM jobs WHERE id = ?1",
                    (hold.job_id.clone(),),
                    |row| row.opt_text(0),
                )
                .await
                .map_err(|error| error.to_string())?
                .flatten();
            let Some(execution) = execution else {
                return Ok(true);
            };
            let ready =
                crate::execution::advancement::advance_execution_with_actions(orch, &execution)
                    .await?;
            if !ready.is_empty() {
                let executor = orch
                    .executor
                    .get()
                    .ok_or_else(|| "no executor is configured".to_string())?;
                executor
                    .execute(
                        orch,
                        crate::effects::executor::Workload::AgentJobs {
                            jobs: ready,
                            cause: crate::execution::jobs::WakeCause::System,
                            credential_prompt_allowed: false,
                        },
                    )
                    .await?;
            }
            Ok(true)
        }
    }
}
