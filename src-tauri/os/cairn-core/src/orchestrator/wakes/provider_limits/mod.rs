mod launch_probe;
mod release;

pub use launch_probe::*;
pub use release::*;

use crate::orchestrator::Orchestrator;
use cairn_attention::wakes::provider_limits::*;
use cairn_common::ids;
use cairn_core_base::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::params;

pub async fn yield_and_arm_provider_limit_hold(
    db: &LocalDb,
    observation: ProviderLimitObservation,
) -> Result<ProviderLimitHold, String> {
    let timerless = matches!(
        observation.boundary_source.as_str(),
        "unknown" | "credits_depleted"
    );
    if !matches!(
        observation.boundary_source.as_str(),
        "rate_limit_event" | "result_text" | "account_switch" | "credits_depleted" | "unknown"
    ) || (observation.boundary_account_id.is_none()
        && observation.retry_not_before.is_none() != timerless)
        || (observation.boundary_account_id.is_some() && observation.retry_not_before.is_none())
    {
        return Err("provider limit boundary and source disagree".into());
    }
    if observation.resume_gate.is_some_and(|gate| {
        !matches!(
            gate,
            RESUME_GATE_TOOL_IN_FLIGHT
                | RESUME_GATE_UNDECLARED_RESET
                | RESUME_GATE_AUTHENTICATION_REQUIRED
        )
    }) {
        return Err("unknown provider limit resume gate".into());
    }
    db.write(move |conn| {
        let observation = observation.clone();
        Box::pin(async move {
            let o = observation;
            let job_id = o.job_id.clone();
            crate::transitions::turn::yield_running_turn_conn(
                conn,
                &o.turn_id,
                crate::models::TurnYieldReason::ProviderLimit,
                o.now,
            )
            .await?;
            let mut rows = conn.query(
                "SELECT 1 FROM jobs j JOIN turns t ON t.id=j.current_turn_id
                 JOIN runs r ON r.id=?3 AND r.job_id=j.id
                 WHERE j.id=?1 AND t.id=?2 AND t.job_id=j.id
                   AND t.state='yielded' AND t.yield_reason='provider_limit'",
                params![o.job_id.as_str(), o.turn_id.as_str(), o.run_id.as_str()],
            ).await?;
            if rows.next().await?.is_none() {
                return Err(DbError::internal("provider limit no longer owns the yielded job head".to_string()));
            }
            drop(rows);
            conn.execute(
                "UPDATE provider_limit_holds SET state='superseded', updated_at=?1
                 WHERE job_id=?2 AND state='active'
                   AND (kind<>'yield' OR turn_id IS NULL OR turn_id<>?3)",
                params![o.now, o.job_id.as_str(), o.turn_id.as_str()],
            ).await?;
            let mut rows = conn.query(
                "SELECT id FROM provider_limit_holds WHERE job_id=?1 AND state='active'",
                (o.job_id.as_str(),),
            ).await?;
            let existing = rows.next().await?.map(|row| row.text(0)).transpose()?;
            drop(rows);
            let id = if let Some(id) = existing {
                let later = "?1 IS NOT NULL AND (retry_not_before IS NULL OR ?1 > retry_not_before)";
                conn.execute(
                    &format!("UPDATE provider_limit_holds SET
                       boundary_source=CASE WHEN {later} THEN ?2 ELSE boundary_source END,
                       boundary_account_id=CASE WHEN {later} THEN ?7 ELSE boundary_account_id END,
                       retry_not_before=CASE WHEN retry_not_before IS NULL THEN ?1 WHEN ?1 IS NULL THEN retry_not_before ELSE MAX(retry_not_before, ?1) END,
                       resume_gate=COALESCE(resume_gate, ?6),
                       observed_text=?3, observed_count=observed_count+1, updated_at=?4
                     WHERE id=?5 AND state='active'"),
                    params![o.retry_not_before, o.boundary_source, o.observed_text, o.now, id.as_str(), o.resume_gate, o.boundary_account_id],
                ).await?;
                id
            } else {
                let id = ids::mint_child(&o.job_id);
                conn.execute(
                    "INSERT INTO provider_limit_holds
                     (id,job_id,run_id,turn_id,backend,account_id,retry_not_before,boundary_source,observed_text,created_at,updated_at,resume_gate,boundary_account_id,kind)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?10,?11,?12,'yield')",
                    params![id.as_str(), o.job_id, o.run_id, o.turn_id, o.backend, o.account_id,
                        o.retry_not_before, o.boundary_source, o.observed_text, o.now, o.resume_gate,
                        o.boundary_account_id],
                ).await?;
                id
            };
            let _ = &job_id;
            let armed = load_conn(conn, &id).await?.ok_or_else(|| DbError::internal("armed hold disappeared".to_string()))?;
            store_active_standing(conn, &armed).await?;
            Ok(armed)
        })
    }).await.map_err(|error| error.to_string())
}

async fn owns_held_job(orch: &Orchestrator, db: &LocalDb, job_id: &str) -> Result<bool, String> {
    let row=db.query_opt("SELECT e.runner_device_id FROM jobs j LEFT JOIN executions e ON e.id=j.execution_id WHERE j.id=?1",(job_id.to_string(),),|row|row.opt_text(0)).await.map_err(|e|e.to_string())?;
    Ok(row.is_some_and(|owner| {
        owner.is_none_or(|owner| owner == orch.anon_device_manager.device_id())
    }))
}

pub async fn queue_job_refusal(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<String>, String> {
    let row = db
        .query_opt(
            "SELECT e.id,
                    EXISTS (SELECT 1 FROM queued_messages q
                             WHERE q.job_id = j.id AND q.kind = 'operator'
                               AND q.delivered_at IS NULL)
               FROM jobs j JOIN executions e ON e.id = j.execution_id
              WHERE j.id = ?1 AND e.issue_id IS NOT NULL",
            (job_id.to_string(),),
            |row| Ok((row.text(0)?, row.i64(1)? != 0)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((execution, operator_message)) = row else {
        return Ok(None);
    };
    if let Some(refusal) =
        crate::execution::queue::batched::launch_refusal(orch, db, &execution, operator_message)
            .await?
    {
        return Ok(Some(refusal));
    }
    if operator_message {
        return Ok(None);
    }
    let state = crate::execution::queue::read_for_launch(orch, &execution, job_id).await?;
    Ok(state.held_label(&execution))
}

async fn queue_yield_in_handoff(
    orch: &Orchestrator,
    db: &LocalDb,
    hold: &ProviderLimitHold,
) -> Result<bool, String> {
    use crate::agent_process::process::RunOccupancy;
    let Some(turn_id) = hold.turn_id.as_deref() else {
        return Ok(false);
    };
    let state = db
        .query_opt_text(
            "SELECT t.state FROM jobs j JOIN turns t ON t.id = j.current_turn_id
              WHERE j.id = ?1 AND t.id = ?2",
            (hold.job_id.clone(), turn_id.to_string()),
        )
        .await
        .map_err(|error| error.to_string())?;
    if state.as_deref() == Some("running") {
        return Ok(true);
    }
    Ok(hold.run_id.as_deref().is_some_and(|run_id| {
        match orch.process_state.get_occupancy(run_id) {
            Some(RunOccupancy::ServingTurn(serving)) => serving.as_str() == turn_id,
            Some(RunOccupancy::AwaitingHost { turn_id: serving }) => serving.as_str() == turn_id,
            _ => false,
        }
    }))
}

pub async fn admit_thread_launch(orch: &Orchestrator, job_id: &str) -> Result<bool, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|e| e.to_string())?;
    if active_supply_hold(&db, job_id).await?.is_some() {
        return Ok(false);
    }
    if queue_job_refusal(orch, &db, job_id).await?.is_some() {
        arm_queue_hold(
            &db,
            job_id,
            HoldKind::Launch,
            None,
            orch.services.clock.now(),
        )
        .await?;
        return Ok(false);
    }
    Ok(true)
}

pub async fn settle_supply_held_start(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    error: &str,
) -> Result<bool, String> {
    let Some(hold) = active_supply_hold(db, job_id).await? else {
        return Ok(false);
    };
    let now = chrono::Utc::now().timestamp();
    let job = job_id.to_string();
    let error = error.to_string();
    let hold_id = hold.id.clone();
    let run_id = db
        .write(move |conn| {
            let (job, error, hold_id) = (job.clone(), error.clone(), hold_id.clone());
            Box::pin(async move {
                record_supply_held_start_conn(conn, &job, None, &hold_id, &error, now).await
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    log::info!(
        "Held job {job_id} for want of supply ({} hold {}); its start is recorded on run {run_id}",
        hold.kind.as_str(),
        hold.id
    );
    crate::execution::advancement::recompute_job(orch, job_id)?;
    let change = crate::notify::run_db_change_for_id(db, &run_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", change);
    let change = crate::notify::job_db_change_for_id(db, job_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", change);
    if hold.kind == HoldKind::Launch
        && hold.retry_not_before.is_none()
        && hold.releasable()
        && hold
            .subject
            .as_deref()
            .and_then(integration_update_model_ref)
            .is_some()
        && crate::orchestrator::models::managed_cli_backend(&hold.backend).is_some_and(|cli| {
            cli.tool(&orch.models_runtime().managed)
                .installed()
                .is_some()
        })
    {
        orch.supply_changed().notify_one();
    }
    Ok(true)
}
