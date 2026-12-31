use crate::agent_process::process::{GoalPause, GoalPauseOwner, PauseIntent, ProcessTurnOwner};
use crate::models::{RunStatus, TurnEndReason, TurnState};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{run_db_blocking, DbResult, RowExt};
use std::collections::HashMap;
use std::sync::Mutex;
use tokio::sync::broadcast;

use super::common::*;
use super::unanswered_calls::{settle_unanswered_calls, InterruptCause};

const DISPLACEABLE_TURN_SQL: &str = "t.state='running'
   AND NOT EXISTS (SELECT 1 FROM agent_waits w WHERE w.job_id=j.id AND w.state IN ('pending','resolving') AND COALESCE(w.hold,'parked')<>'inline')
   AND NOT EXISTS (SELECT 1 FROM provider_limit_holds h WHERE h.job_id=j.id AND h.state='active')
   AND NOT EXISTS (SELECT 1 FROM queued_messages q WHERE q.job_id=j.id AND q.kind='operator'
         AND (q.delivered_at IS NULL OR q.delivered_at >= COALESCE(
               (SELECT COALESCE(p.ended_at, p.updated_at) FROM turns p WHERE p.id=t.predecessor_id),
               t.created_at)))";

pub async fn displace_execution(orch: &Orchestrator, execution_id: &str) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .map_err(|error| error.to_string())?;
    let jobs = db
        .query_all(
            format!(
                "SELECT j.id FROM jobs j JOIN turns t ON t.id=j.current_turn_id
                  WHERE j.execution_id=?1 AND {DISPLACEABLE_TURN_SQL}"
            ),
            (execution_id.to_string(),),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?;
    for job_id in jobs {
        let lock = orch.job_launch_lock(&job_id);
        let orch = orch.clone();
        let db = db.clone();
        let execution_id = execution_id.to_owned();
        tokio::task::spawn_blocking(move || {
            let _guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            run_db_blocking(|| async {
                let eligible = db
                    .query_opt_text(
                        format!(
                            "SELECT j.id FROM jobs j JOIN turns t ON t.id=j.current_turn_id
                              WHERE j.id=?1 AND {DISPLACEABLE_TURN_SQL}"
                        ),
                        (job_id.clone(),),
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                if eligible.is_none() {
                    return Ok(());
                }
                let (_queue, boundary) =
                    crate::execution::queue::displacement_boundary(&orch, &execution_id).await?;
                let Some((seat_epoch, _)) = boundary else {
                    return Ok(());
                };
                cairn_attention::wakes::provider_limits::arm_queue_hold(
                    &db,
                    &job_id,
                    cairn_attention::wakes::provider_limits::HoldKind::Yield,
                    Some(seat_epoch),
                    orch.services.clock.now(),
                )
                .await?;
                Ok::<_, String>(())
            })
        })
        .await
        .map_err(|error| error.to_string())??;
    }
    Ok(())
}

pub(crate) async fn displace_at_tool_boundary(orch: &Orchestrator, run_id: &str, job_id: &str) {
    let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await else {
        return;
    };
    let Ok(Some((execution_id, hold_id, seat_epoch))) = db
        .query_opt(
            "SELECT j.execution_id,h.id,h.subject FROM provider_limit_holds h
               JOIN jobs j ON j.id=h.job_id JOIN turns t ON t.id=j.current_turn_id
              WHERE h.job_id=?1 AND h.run_id=?2 AND t.id=h.turn_id AND t.state='running'
                AND h.state='active' AND h.kind='yield' AND h.boundary_source='queue'
                AND NOT EXISTS (SELECT 1 FROM queued_messages q
                    WHERE q.job_id=j.id AND q.kind='operator'
                    AND (q.delivered_at IS NULL OR q.delivered_at >= COALESCE(
                        (SELECT COALESCE(p.ended_at,p.updated_at)
                           FROM turns p WHERE p.id=t.predecessor_id), t.created_at)))",
            (job_id.to_string(), run_id.to_string()),
            |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
        )
        .await
    else {
        return;
    };
    let Ok((_queue, boundary)) =
        crate::execution::queue::displacement_boundary(orch, &execution_id).await
    else {
        return;
    };
    if !boundary.is_some_and(|(epoch, _)| Some(epoch) == seat_epoch) {
        if let Err(error) = cairn_attention::wakes::provider_limits::cancel_stale_queue_yield(
            &db,
            &hold_id,
            orch.services.clock.now(),
        )
        .await
        {
            log::warn!("Could not retire stale queue yield {hold_id}: {error}");
        }
        return;
    }
    let orch = orch.clone();
    let run_id = run_id.to_string();
    let job_id = job_id.to_string();
    cairn_common::task::spawn(async move {
        loop {
            tokio::time::sleep(SUSPEND_HANDOFF_GRACE).await;
            let (worker, run, job, hold) = (
                orch.clone(),
                run_id.clone(),
                job_id.clone(),
                hold_id.clone(),
            );
            let parked = tokio::task::spawn_blocking(move || {
                park_queue_boundary_for_hold(&worker, &run, &job, Some(&hold))
            })
            .await;
            match parked {
                Ok(Ok(Some(true))) => {
                    if let Err(error) = crate::execution::queue::settle(&orch).await {
                        log::warn!("Queue settle after boundary park failed: {error}");
                    }
                    return;
                }
                Ok(Ok(Some(false))) => continue,
                Ok(Ok(None)) => return,
                Ok(Err(error)) => {
                    log::warn!("Queue boundary park failed: {error}");
                    return;
                }
                Err(error) => {
                    log::warn!("Queue boundary worker failed: {error}");
                    return;
                }
            }
        }
    });
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn park_queue_boundary(
    orch: &Orchestrator,
    run_id: &str,
    job_id: &str,
) -> Result<Option<bool>, String> {
    park_queue_boundary_for_hold(orch, run_id, job_id, None)
}

fn park_queue_boundary_for_hold(
    orch: &Orchestrator,
    run_id: &str,
    job_id: &str,
    expected_hold: Option<&str>,
) -> Result<Option<bool>, String> {
    let lock = orch.job_launch_lock(job_id);
    let guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let owner = orch
        .process_state
        .capture_process_identity(run_id)
        .and_then(|identity| {
            orch.process_state
                .capture_turn_owner_for_identity(&identity)
        });
    let (yielded, notice) = run_db_blocking(|| async {
        let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
            .await
            .map_err(|error| error.to_string())?;
        let Some((turn_id, execution_id, hold_id, seat_epoch)) = db.query_opt(
            "SELECT t.id,j.execution_id,h.id,h.subject FROM jobs j JOIN turns t ON t.id=j.current_turn_id
             JOIN provider_limit_holds h ON h.job_id=j.id AND h.turn_id=t.id
             WHERE j.id=?1 AND t.run_id=?2 AND t.state='running'
               AND h.state='active' AND h.kind='yield' AND h.boundary_source='queue'
               AND NOT EXISTS (SELECT 1 FROM agent_waits w WHERE w.job_id=j.id AND w.state IN ('pending','resolving') AND COALESCE(w.hold,'parked')<>'inline')",
            (job_id.to_string(), run_id.to_string()),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.opt_text(3)?)),
        ).await.map_err(|error| error.to_string())? else { return Ok((None, None)); };
        if expected_hold.is_some_and(|expected| expected != hold_id) {
            return Ok((None, None));
        }
        let (_queue, boundary) =
            crate::execution::queue::displacement_boundary(orch, &execution_id).await?;
        let Some((_, parked)) = boundary.filter(|(epoch, _)| Some(epoch) == seat_epoch.as_ref())
        else {
            cairn_attention::wakes::provider_limits::cancel_stale_queue_yield(
                &db,
                &hold_id,
                orch.services.clock.now(),
            )
            .await?;
            return Ok((None, None));
        };
        if !super::unanswered_calls::open_call_names(&db, run_id, &turn_id)
            .await
            .map_err(|error| error.to_string())?
            .is_empty()
        {
            return Ok((Some(false), None));
        }
        let now = orch.services.clock.now();
        let evidence = crate::execution::queue::verified_stop(orch, &execution_id).await?;
        let notice_turn = turn_id.clone();
        let stopped = db
            .write(move |conn| {
                let turn_id = turn_id.clone();
                let hold_id = hold_id.clone();
                let evidence = evidence.clone();
                Box::pin(async move {
                    let mut current = conn
                        .query(
                            "SELECT 1 FROM provider_limit_holds h JOIN jobs j ON j.id=h.job_id
                     JOIN turns t ON t.id=j.current_turn_id
                     WHERE h.id=?1 AND t.id=?2 AND t.state='running'
                     AND h.turn_id=t.id AND h.state='active' AND h.kind='yield'
                     AND h.boundary_source='queue'
                     AND NOT EXISTS (SELECT 1 FROM queued_messages q
                         WHERE q.job_id=j.id AND q.kind='operator'
                         AND (q.delivered_at IS NULL OR q.delivered_at >= COALESCE(
                            (SELECT COALESCE(p.ended_at,p.updated_at)
                               FROM turns p WHERE p.id=t.predecessor_id), t.created_at)))",
                            (hold_id.as_str(), turn_id.as_str()),
                        )
                        .await?;
                    let eligible = current.next().await?.is_some();
                    drop(current);
                    if !eligible {
                        return Ok(false);
                    }
                    if !crate::transitions::turn::yield_running_turn_conn(
                        conn,
                        &turn_id,
                        crate::models::TurnYieldReason::ProviderLimit,
                        now,
                    )
                    .await?
                    {
                        return Ok(false);
                    }
                    if let Some(evidence) = evidence {
                        evidence.record_conn(conn, &turn_id, now).await?;
                    }
                    Ok(true)
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        Ok::<_, String>((
            stopped.then_some(true),
            stopped.then_some((notice_turn, parked)),
        ))
    })?;
    if let Some((turn, parked)) = notice {
        let line = if parked {
            "Parked"
        } else {
            cairn_attention::wakes::provider_limits::QUEUED
        };
        if let Err(error) = crate::messages::transcript::insert_system_message_sync(
            orch,
            run_id,
            None,
            Some(&turn),
            line,
            serde_json::json!({"kind":"queue_yield", "parked":parked}),
        ) {
            log::warn!("Could not record committed queue yield for {turn}: {error}");
        }
    }
    if yielded == Some(true) {
        park_owned_turn_launch_locked(orch, run_id, owner.as_ref())?;
    }
    drop(guard);
    if yielded == Some(true) {
        publish_retained_turn_idle(orch, run_id);
    }
    Ok(yielded)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExternalStop {
    Operator,
    ProviderChange,
}

impl ExternalStop {
    fn withdrawal_cause(self) -> cairn_core_base::handoff::WithdrawalCause {
        use cairn_core_base::handoff::WithdrawalCause;
        match self {
            Self::Operator => WithdrawalCause::OperatorStop,
            Self::ProviderChange => WithdrawalCause::ProviderChange,
        }
    }
}

pub fn stop_active_turn_for_run(orch: &Orchestrator, run_id: &str, stop: ExternalStop) {
    let job_id = job_id_for_run(orch, run_id);
    let launch_lock = job_id.as_deref().map(|id| orch.job_launch_lock(id));
    let (identity, owner, turn_id) = {
        let _guard = launch_lock
            .as_ref()
            .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
        let identity = orch.process_state.capture_process_identity(run_id);
        let owner = identity
            .as_ref()
            .and_then(|identity| orch.process_state.capture_turn_owner_for_identity(identity));
        if orch.has_terminal_completion_claim(run_id) {
            return;
        }
        let turn_id = owner
            .as_ref()
            .map(|owner| owner.turn_id().to_string())
            .or_else(|| active_turn_id_for_run(orch, run_id));
        (identity, owner, turn_id)
    };
    cancel_owned_waits_for_run(orch, run_id, stop);
    let Some(turn_id) = turn_id else {
        return;
    };
    if let Err(error) =
        settle_live_turn_calls(orch, Some(run_id), &turn_id, TurnSettlement::UserStop)
    {
        log::warn!("Failed to answer stopped turn {turn_id} for run {run_id}: {error}");
    }
    let guard = launch_lock
        .as_ref()
        .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
    if orch.has_terminal_completion_claim(run_id) {
        return;
    }
    if identity.as_ref().is_some_and(|identity| {
        !orch.process_state.is_process_identity_current(identity)
            || owner.as_ref().map_or_else(
                || {
                    !matches!(
                        run_status(orch, run_id).as_deref(),
                        Some("starting" | "live")
                    )
                },
                |owner| !orch.process_state.is_turn_owner_current(owner),
            )
    }) {
        return;
    }
    let change = settle_live_turn_outcome(orch, &turn_id, TurnSettlement::UserStop);
    drop(guard);
    match change {
        Ok(Some(change)) => {
            let _ = orch.services.emitter.emit("db-change", change);
        }
        Ok(None) => {}
        Err(error) => log::warn!("Failed to stop turn {turn_id} for run {run_id}: {error}"),
    }
}

fn cancel_owned_waits_for_run(orch: &Orchestrator, run_id: &str, stop: ExternalStop) {
    orch.write_stops.raise(run_id);
    let cause = stop.withdrawal_cause();
    let cancelled = run_db_blocking({
        let owned = orch.clone();
        let run_id = run_id.to_string();
        move || async move {
            let db = cairn_core_base::routing::owning_db_for_run(&owned.db, &run_id)
                .await
                .map_err(|error| error.to_string())?;
            crate::runs::durable_suspend::cancel_run_waits_for_stop(&db, &run_id, cause).await?;
            crate::runs::batches::call_batches::announce_for_run(&owned, &db, &run_id).await;
            Ok(())
        }
    });
    match cancelled {
        Ok(()) => crate::orchestrator::base_advance::on_branch_hold_released_for_run(orch, run_id),
        Err(error) => log::warn!("Failed to cancel owned wait for run {run_id}: {error}"),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TurnSettlement {
    UserStop,
    OperatorCompact,
}

pub(crate) fn settle_live_turn(
    orch: &Orchestrator,
    run_id: Option<&str>,
    turn_id: &str,
    settlement: TurnSettlement,
    locked_job_id: &str,
) -> Result<bool, String> {
    let job_id = run_db_blocking({
        let dbs = orch.db.clone();
        let turn_id = turn_id.to_string();
        move || async move {
            let db = cairn_core_base::routing::owning_db_for_turn(&dbs, &turn_id)
                .await
                .map_err(|error| error.to_string())?;
            db.query_opt_text("SELECT job_id FROM turns WHERE id=?1", (turn_id,))
                .await
                .map_err(|error| error.to_string())
        }
    })?;
    let launch_lock = job_id
        .as_deref()
        .filter(|id| *id != locked_job_id)
        .map(|id| orch.job_launch_lock(id));
    let guard = launch_lock
        .as_ref()
        .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
    if orch.is_turn_terminal_claimed(turn_id) {
        return Err(format!(
            "Turn {turn_id} is finishing its terminal completion; retry Compact"
        ));
    }
    drop(guard);
    settle_live_turn_calls(orch, run_id, turn_id, settlement)?;
    let guard = launch_lock
        .as_ref()
        .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
    if orch.is_turn_terminal_claimed(turn_id) {
        return Err(format!(
            "Turn {turn_id} is finishing its terminal completion; retry Compact"
        ));
    }
    let change = settle_live_turn_outcome(orch, turn_id, settlement)?;
    drop(guard);
    let Some(change) = change else {
        return Ok(false);
    };
    let _ = orch.services.emitter.emit("db-change", change);
    Ok(true)
}

fn settle_live_turn_calls(
    orch: &Orchestrator,
    run_id: Option<&str>,
    turn_id: &str,
    settlement: TurnSettlement,
) -> Result<(), String> {
    let state = turn_state(orch, turn_id).ok_or_else(|| format!("turn {turn_id} was not found"))?;
    if state == "running" {
        if let Some(run_id) = run_id {
            if let Err(error) =
                settle_unanswered_calls(orch, run_id, turn_id, InterruptCause::UserStop)
            {
                let error = format!("failed to settle pending run tool results for run {run_id} turn {turn_id}: {error}");
                match settlement {
                    TurnSettlement::UserStop => log::warn!("{error}"),
                    TurnSettlement::OperatorCompact => return Err(error),
                }
            }
        }
    }
    Ok(())
}

fn settle_live_turn_outcome(
    orch: &Orchestrator,
    turn_id: &str,
    settlement: TurnSettlement,
) -> Result<Option<serde_json::Value>, String> {
    let state = turn_state(orch, turn_id).ok_or_else(|| format!("turn {turn_id} was not found"))?;
    match (state.as_str(), settlement) {
        ("running", TurnSettlement::UserStop) => settle_turn_interruption(
            orch,
            turn_id,
            Some(TurnEndReason::UserStop),
            super::common::FailureOwner::Operator,
        )
        .map(Some),
        ("pending" | "yielded", TurnSettlement::UserStop) => settle_turn_outcome(
            orch,
            turn_id,
            TurnState::Cancelled,
            Some(TurnEndReason::UserStop),
            super::common::FailureOwner::Operator,
        )
        .map(Some),
        ("running" | "pending" | "yielded", TurnSettlement::OperatorCompact) => {
            settle_turn_outcome(
                orch,
                turn_id,
                TurnState::Cancelled,
                Some(TurnEndReason::OperatorCompact),
                super::common::FailureOwner::Operator,
            )
            .map(Some)
        }
        _ => Ok(None),
    }
}

pub(crate) fn stop_unsent_turn(orch: &Orchestrator, turn_id: &str) -> Result<(), String> {
    if let Some(change) = settle_live_turn_outcome(orch, turn_id, TurnSettlement::UserStop)? {
        let _ = orch.services.emitter.emit("db-change", change);
    }
    Ok(())
}

fn running_terminals_for_job(orch: &Orchestrator, job_id: &str) -> Vec<(String, String)> {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|e| e.to_string())?;
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id, session_id
                         FROM job_terminals
                         WHERE job_id = ?1
                           AND status = 'running'",
                        (job_id.as_str(),),
                    )
                    .await?;
                let mut terminals = Vec::new();
                while let Some(row) = rows.next().await? {
                    terminals.push((row.text(0)?, row.text(1)?));
                }
                Ok(terminals)
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
    .unwrap_or_default()
}

pub fn suspend_run_for_durable_wait(
    orch: &Orchestrator,
    run_id: &str,
    exit_reason: &str,
    owner: GoalPauseOwner,
) -> Result<(), String> {
    let _ = exit_reason;
    stop_session_internal(orch, run_id, StopReason::Park(owner))?;
    Ok(())
}

pub const SUSPEND_HANDOFF_GRACE: std::time::Duration = std::time::Duration::from_millis(250);

struct ParkSlot {
    generation: u64,
    done: broadcast::Sender<Result<(), String>>,
}

#[derive(Default)]
pub struct ParkSlots(Mutex<HashMap<String, ParkSlot>>);

impl ParkSlots {
    #[doc(hidden)]
    pub fn armed(&self, run_id: &str) -> bool {
        self.0.lock().unwrap().contains_key(run_id)
    }
}

pub fn suspend_run_for_durable_wait_after_handoff(
    orch: &Orchestrator,
    run_id: &str,
    exit_reason: &str,
    turn_owner: Option<ProcessTurnOwner>,
    owner: GoalPauseOwner,
) {
    let Some(turn_owner) = turn_owner else {
        log::info!("{exit_reason} on {run_id} has no yielded turn owner; nothing to park");
        return;
    };
    if !stake_owned_goal_pause(orch, run_id, &turn_owner, owner, exit_reason) {
        return;
    }
    suspend_owned_run_after_handoff_then(orch, run_id, exit_reason, Some(turn_owner), |_| async {});
}

fn stake_owned_goal_pause(
    orch: &Orchestrator,
    run_id: &str,
    turn_owner: &ProcessTurnOwner,
    owner: GoalPauseOwner,
    exit_reason: &str,
) -> bool {
    let job_id = job_id_for_run(orch, run_id);
    let launch_lock = job_id.as_deref().map(|id| orch.job_launch_lock(id));
    let _guard = launch_lock
        .as_ref()
        .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
    if turn_owner.run_id() != run_id || !orch.process_state.is_turn_owner_current(turn_owner) {
        log::info!(
            "{exit_reason} on {run_id}: turn {} no longer owns the run; not staking its pause",
            turn_owner.turn_id()
        );
        return false;
    }
    if let Err(error) = crate::backends::stdin::pause_goal_for_durable_wait(
        &orch.process_state,
        run_id,
        PauseIntent::Stake(GoalPause::Owned(owner)),
    ) {
        log::warn!("Failed to pause goal for {exit_reason} on {run_id}: {error}");
        return false;
    }
    true
}

pub(crate) fn suspend_owned_run_after_handoff_then<F, Fut>(
    orch: &Orchestrator,
    run_id: &str,
    exit_reason: &str,
    turn_owner: Option<ProcessTurnOwner>,
    after_park: F,
) where
    F: FnOnce(Result<(), String>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    if turn_owner
        .as_ref()
        .is_none_or(|owner| !orch.process_state.is_turn_owner_current(owner))
    {
        cairn_common::task::spawn(after_park(Ok(())));
        return;
    }
    let mut parked = arm_coalesced_park(orch, run_id, exit_reason, turn_owner);
    cairn_common::task::spawn(async move {
        let outcome = match parked.recv().await {
            Ok(outcome) => outcome,
            Err(error) => Err(format!("durable-wait park reported no outcome: {error}")),
        };
        after_park(outcome).await;
    });
}

fn arm_coalesced_park(
    orch: &Orchestrator,
    run_id: &str,
    exit_reason: &str,
    turn_owner: Option<ProcessTurnOwner>,
) -> broadcast::Receiver<Result<(), String>> {
    let (generation, done, parked) = {
        let mut slots = orch.park_slots.0.lock().unwrap();
        let slot = slots.entry(run_id.to_string()).or_insert_with(|| ParkSlot {
            generation: 0,
            done: broadcast::channel(1).0,
        });
        slot.generation += 1;
        (slot.generation, slot.done.clone(), slot.done.subscribe())
    };
    let orch = orch.clone();
    let run_id = run_id.to_string();
    let exit_reason = exit_reason.to_string();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(SUSPEND_HANDOFF_GRACE).await;
        if !park_generation_is_current(&orch, &run_id, generation) {
            return;
        }
        let joined = {
            let orch = orch.clone();
            let run_id = run_id.clone();
            tokio::task::spawn_blocking(move || {
                park_owned_turn(&orch, &run_id, turn_owner.as_ref())
            })
            .await
        };
        let parked = match joined {
            Ok(result) => result,
            Err(join_error) => Err(format!("park worker panicked: {join_error}")),
        };
        if let Err(error) = &parked {
            log::warn!("deferred {exit_reason} park failed for run {run_id}: {error}");
        }
        // WHY: The post-park steer must see a retired slot before waiters can resume.
        retire_park_slot(&orch, &run_id, generation);
        if parked.is_ok() {
            let steer = (orch.clone(), run_id.clone());
            let _ = tokio::task::spawn_blocking(move || {
                crate::messages::delivery::steer_park_for_waiting_wake(&steer.0, &steer.1)
            })
            .await;
        }
        let _ = done.send(parked);
    });
    parked
}

#[doc(hidden)]
pub fn park_owned_turn(
    orch: &Orchestrator,
    run_id: &str,
    owner: Option<&ProcessTurnOwner>,
) -> Result<(), String> {
    let Some(owner) = owner else {
        return Ok(());
    };
    let job_id = job_id_for_run(orch, run_id);
    let launch_lock = job_id.as_deref().map(|id| orch.job_launch_lock(id));
    let guard = launch_lock
        .as_ref()
        .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
    let parked = park_owned_turn_launch_locked(orch, run_id, Some(owner))?;
    drop(guard);
    if parked {
        publish_retained_turn_idle(orch, run_id);
    }
    Ok(())
}

fn park_owned_turn_launch_locked(
    orch: &Orchestrator,
    run_id: &str,
    owner: Option<&ProcessTurnOwner>,
) -> Result<bool, String> {
    let Some(owner) = owner else {
        return Ok(false);
    };
    if owner.process_identity().run_id() != run_id
        || !orch.process_state.is_turn_owner_current(owner)
    {
        return Ok(false);
    }
    if turn_state(orch, owner.turn_id()).as_deref() != Some("yielded") {
        log::warn!(
            "Refusing durable park for run {run_id}: turn {} is not durably yielded",
            owner.turn_id()
        );
        return Ok(false);
    }
    if !orch.process_state.retire_turn_accounting_if_owned(owner) {
        return Ok(false);
    }
    if let Err(error) = crate::backends::stdin::send_interrupt(
        &orch.process_state,
        run_id,
        PauseIntent::Reassert,
        cairn_models::interface::session::InterruptCause::DurablePark,
    ) {
        log::warn!("Failed to interrupt owned durable park for {run_id}: {error}");
    }
    let parked = orch.process_state.transition_to_warm_if_owned(owner);
    Ok(parked)
}

pub(super) fn publish_retained_turn_idle(orch: &Orchestrator, run_id: &str) {
    if let Some(job_id) = job_id_for_run(orch, run_id) {
        if let Err(error) = crate::execution::advancement::recompute_job(orch, &job_id) {
            log::warn!("Failed to recompute idle job {job_id}: {error}");
        }
        super::review_push::emit_for_turn_end(orch, &job_id);
    }
    crate::backends::codex::emit_codex_run_turn_completed(&orch.services.emitter, run_id);
}

fn park_generation_is_current(orch: &Orchestrator, run_id: &str, generation: u64) -> bool {
    orch.park_slots
        .0
        .lock()
        .unwrap()
        .get(run_id)
        .is_some_and(|slot| slot.generation == generation)
}

fn retire_park_slot(orch: &Orchestrator, run_id: &str, generation: u64) {
    let mut slots = orch.park_slots.0.lock().unwrap();
    if slots
        .get(run_id)
        .is_some_and(|slot| slot.generation == generation)
    {
        slots.remove(run_id);
    }
}

fn child_run_ids_for_run(orch: &Orchestrator, run_id: &str) -> Vec<String> {
    let Some(job_id) = job_id_for_run(orch, run_id) else {
        return Vec::new();
    };
    let dbs = orch.db.clone();
    let run_id = run_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
            .await
            .map_err(|e| e.to_string())?;
        db.read(|conn| {
            Box::pin(async move {
                let descendant_job_ids = find_descendant_job_ids(conn, &job_id).await?;
                if descendant_job_ids.is_empty() {
                    return Ok(Vec::new());
                }
                get_running_runs_for_jobs(conn, &descendant_job_ids).await
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
    .unwrap_or_default()
}

pub(crate) async fn find_descendant_job_ids(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Vec<String>> {
    let mut all_descendants = Vec::new();
    let mut current_parents = vec![job_id.to_string()];

    while !current_parents.is_empty() {
        let mut children = Vec::new();
        for parent_id in &current_parents {
            let mut rows = conn
                .query(
                    "SELECT id
                     FROM jobs
                     WHERE parent_job_id = ?1",
                    (parent_id.as_str(),),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                children.push(row.text(0)?);
            }
        }

        if children.is_empty() {
            break;
        }

        all_descendants.extend(children.clone());
        current_parents = children;
    }

    Ok(all_descendants)
}

async fn get_running_runs_for_jobs(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_ids: &[String],
) -> DbResult<Vec<String>> {
    let mut run_ids = Vec::new();
    for job_id in job_ids {
        let mut rows = conn
            .query(
                "SELECT id
                 FROM runs
                 WHERE job_id = ?1
                   AND status IN ('starting', 'live')",
                (job_id.as_str(),),
            )
            .await?;
        while let Some(row) = rows.next().await? {
            run_ids.push(row.text(0)?);
        }
    }
    Ok(run_ids)
}

pub fn live_run_id_for_job(orch: &Orchestrator, job_id: &str) -> Option<String> {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    let (head_run, live_runs) = run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|e| e.to_string())?;
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT t.run_id FROM jobs j JOIN turns t ON t.id = j.current_turn_id
                         WHERE j.id = ?1",
                        (job_id.as_str(),),
                    )
                    .await?;
                let head_run = match rows.next().await? {
                    Some(row) => row.opt_text(0)?,
                    None => None,
                };
                drop(rows);
                let live = get_running_runs_for_jobs(conn, std::slice::from_ref(&job_id)).await?;
                Ok((head_run, live))
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
    .ok()?;
    if let Some(head_run) = head_run {
        if orch.process_state.has_process(&head_run) == Some(true) {
            return Some(head_run);
        }
    }
    live_runs
        .iter()
        .find(|run_id| orch.process_state.has_process(run_id) == Some(true))
        .cloned()
        .or_else(|| live_runs.into_iter().next())
}

pub async fn stop_workflow(orch: &Orchestrator, workflow_job_id: &str) -> Result<(), String> {
    let Some(run_id) = live_run_id_for_job(orch, workflow_job_id) else {
        log::info!("stop_workflow: no live run for job {workflow_job_id}; nothing to stop");
        return Ok(());
    };
    orch.process_state.mark_workflow_stop_requested(&run_id);
    let _ = stop_session(orch, &run_id);
    let fence = orch
        .process_state
        .workflow_lease(&run_id)
        .ok_or_else(|| format!("workflow {run_id} has no live executor binding"))?;
    crate::fleet::residency::stop(orch, &fence, &run_id).await
}

pub fn stop_call(orch: &Orchestrator, call_run_id: &str) -> Result<(), String> {
    match run_status(orch, call_run_id).as_deref() {
        None => return Err(format!("Call run {call_run_id} not found")),
        Some(status) if is_terminal_run_status(status) => {
            log::info!("stop_call: run {call_run_id} already terminal ({status}); nothing to stop");
            return Ok(());
        }
        Some(_) => {}
    }
    if !is_workflow_child_run(orch, call_run_id) {
        return Err(format!(
            "Run {call_run_id} is not a workflow child call; refusing stop_call"
        ));
    }
    kill_session_with_reason(orch, call_run_id, "user_stop", TerminalPolicy::Finalize)
}

fn is_terminal_run_status(status: &str) -> bool {
    matches!(
        status,
        "exited" | "crashed" | "complete" | "completed" | "failed"
    )
}

fn is_workflow_child_run(orch: &Orchestrator, run_id: &str) -> bool {
    let dbs = orch.db.clone();
    let run_id = run_id.to_string();
    let parent_agent_config_id = run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
            .await
            .map_err(|e| e.to_string())?;
        db.read(|conn| {
            let run_id = run_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT parent.agent_config_id FROM runs r \
                         JOIN jobs j ON r.job_id = j.id \
                         JOIN jobs parent ON j.parent_job_id = parent.id \
                         WHERE r.id = ?1 LIMIT 1",
                        (run_id.as_str(),),
                    )
                    .await?;
                Ok(rows.next().await?.and_then(|row| row.text(0).ok()))
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
    .unwrap_or(None);
    crate::execution::jobs::is_workflow_agent_config(parent_agent_config_id.as_deref())
}

pub fn operator_stop_run(
    orch: &Orchestrator,
    run_id: &str,
    origin: StopOrigin,
) -> Result<(), String> {
    let job_id = job_id_for_run(orch, run_id);
    match &job_id {
        Some(job_id) => crate::execution::jobs::record_goal_intent_attributed(
            orch,
            job_id,
            crate::execution::jobs::GoalIntent::Off,
            origin.remote_action("stop_run"),
        )?,
        None if matches!(&origin, StopOrigin::RemoteClient(_)) => {
            return Err("Remote stop requires a run with an owning job".into());
        }
        None => {}
    }
    let stopped = stop_session(orch, run_id);
    if let Some(job_id) = &job_id {
        orch.inference().operator_stopped(orch, job_id);
        if stopped.is_ok() && origin.is_operator() {
            crate::execution::delegation::runtime::operator_park::after_operator_stop(orch, job_id);
            crate::notifications::parent_wakes::operator_stopped(orch, job_id);
        }
    }
    stopped
}

#[derive(Debug, Clone)]
pub enum StopOrigin {
    StopButton,
    RemoteClient(Box<cairn_db::remote_lifecycle::RemoteActor>),
    Cairn,
}

impl StopOrigin {
    fn remote_action(
        &self,
        action: &'static str,
    ) -> Option<(cairn_db::remote_lifecycle::RemoteActor, &'static str)> {
        match self {
            Self::RemoteClient(actor) => Some((actor.as_ref().clone(), action)),
            _ => None,
        }
    }

    fn is_operator(&self) -> bool {
        match self {
            Self::StopButton | Self::RemoteClient(_) => true,
            Self::Cairn => false,
        }
    }
}

pub fn operator_stop_job(
    orch: &Orchestrator,
    job_id: &str,
    origin: StopOrigin,
) -> Result<(), String> {
    let operator_stop = origin.is_operator();
    if job_exists(orch, job_id)? {
        crate::execution::jobs::record_goal_intent_attributed(
            orch,
            job_id,
            crate::execution::jobs::GoalIntent::Off,
            origin.remote_action("stop_job"),
        )?;
    }
    let stopped = stop_job(orch, job_id);
    orch.inference().operator_stopped(orch, job_id);
    if stopped.is_ok() && operator_stop {
        crate::execution::delegation::runtime::operator_park::after_operator_stop(orch, job_id);
        crate::notifications::parent_wakes::operator_stopped(orch, job_id);
    }
    stopped
}

pub fn stop_session(orch: &Orchestrator, run_id: &str) -> Result<(), String> {
    let child_run_ids = child_run_ids_for_run(orch, run_id);

    for child_run_id in &child_run_ids {
        log::info!(
            "Stopping child run {} (parent run {} stopped)",
            child_run_id,
            run_id
        );
        let _ = stop_session_internal(orch, child_run_id, StopReason::OperatorStop);
    }

    stop_session_internal(orch, run_id, StopReason::OperatorStop)
}

pub fn interrupt_turn_for_message(orch: &Orchestrator, run_id: &str) -> Result<(), String> {
    stop_session_internal(orch, run_id, StopReason::Message)
}

pub fn stop_job(orch: &Orchestrator, job_id: &str) -> Result<(), String> {
    if let Some(run_id) = live_run_id_for_job(orch, job_id) {
        return stop_session(orch, &run_id);
    }
    if !job_exists(orch, job_id)? {
        return Ok(());
    }

    for child_run_id in descendant_running_run_ids_for_job(orch, job_id) {
        log::info!(
            "Stopping child run {} (job-level stop of {})",
            child_run_id,
            job_id
        );
        let _ = stop_session_internal(orch, &child_run_id, StopReason::OperatorStop);
    }

    cancel_open_input_and_live_turns_for_job(orch, job_id)?;
    crate::execution::advancement::recompute_job(orch, job_id).map_err(|error| {
        format!("Failed to recompute job {job_id} after job-level stop: {error}")
    })?;

    orch.pr().merge_inputs_changed(orch, job_id);

    let (prompt_change, turn_change) = run_db_blocking({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        move || async move {
            let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())?;
            Ok((
                crate::notify::prompt_db_change_for_job(&db, &job_id, "update").await,
                crate::notify::turn_db_change_for_job_id(&db, &job_id, "update").await,
            ))
        }
    })?;
    let _ = orch.services.emitter.emit("db-change", prompt_change);
    let _ = orch.services.emitter.emit("db-change", turn_change);

    Ok(())
}

pub fn resolution_exit_reason(resolution: crate::transitions::Resolution) -> &'static str {
    match resolution {
        crate::transitions::Resolution::Merged => "issue_merged",
        crate::transitions::Resolution::Closed => "issue_closed",
        crate::transitions::Resolution::Done => "issue_done",
    }
}

pub fn stop_job_for_resolution(
    orch: &Orchestrator,
    job_id: &str,
    resolution: crate::transitions::Resolution,
) -> Result<(), String> {
    stop_job_for_resolution_preserving_run(orch, job_id, resolution, None)
}

pub(crate) fn resolution_for_exit_reason(
    exit_reason: &str,
) -> Option<crate::transitions::Resolution> {
    match exit_reason {
        "issue_merged" => Some(crate::transitions::Resolution::Merged),
        "issue_closed" => Some(crate::transitions::Resolution::Closed),
        "issue_done" => Some(crate::transitions::Resolution::Done),
        _ => None,
    }
}

pub fn stop_job_for_resolution_preserving_run(
    orch: &Orchestrator,
    job_id: &str,
    resolution: crate::transitions::Resolution,
    response_run_id: Option<&str>,
) -> Result<(), String> {
    let revocation = run_db_blocking({
        let orch = orch.clone();
        let job_id = job_id.to_string();
        let response_run_id = response_run_id.map(str::to_string);
        move || async move {
            let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id)
                .await
                .map_err(|error| error.to_string())?;
            revoke_for_resolution(
                &orch,
                &db,
                std::slice::from_ref(&job_id),
                RevokeRoots::Descend,
                resolution,
                response_run_id.as_deref(),
            )
            .await
        }
    })?;
    let mut errors = settle_revoked_calls(orch, &revocation, resolution, response_run_id);
    let runs: Vec<String> =
        retain_resolution_responses(orch, &revocation, resolution, response_run_id)
            .into_iter()
            .map(|revoked| revoked.run)
            .collect();
    errors.extend(
        end_resolution_runs(orch, &runs, resolution)
            .into_iter()
            .map(|(_, error)| error),
    );
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("; "))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RevokeRoots {
    Archive,
    Descend,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Revocation {
    pub jobs: Vec<String>,
    pub turns: Vec<(String, String)>,
    pub runs: Vec<RevokedRun>,
    pub not_cancelled: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RevokedRun {
    pub run: String,
    pub job: String,
    pub in_flight: bool,
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn revoke_descendants_for_test(
    orch: &Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    roots: &[String],
    resolution: crate::transitions::Resolution,
) -> Result<Vec<String>, String> {
    revoke_for_resolution(orch, db, roots, RevokeRoots::Descend, resolution, None)
        .await
        .map(|revocation| revocation.jobs)
}

pub(crate) async fn revoke_for_resolution(
    orch: &Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    roots: &[String],
    mode: RevokeRoots,
    resolution: crate::transitions::Resolution,
    response_run_id: Option<&str>,
) -> Result<Revocation, String> {
    let reason = resolution_exit_reason(resolution);
    let roots_json = serde_json::to_string(roots).map_err(|error| error.to_string())?;
    let registered =
        serde_json::to_string(&orch.process_state.run_ids()).map_err(|error| error.to_string())?;
    let process_state = orch.process_state.clone();
    let openings = std::sync::Arc::new(orch.job_openings().begin_resolution());
    let (mut revocation, forwards, waiting_jobs) = db
        .write(|conn| {
            let openings = openings.clone();
            let mut launchable = roots.to_vec();
            let roots_json = roots_json.clone();
            let registered = registered.clone();
            let process_state = process_state.clone();
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp();
                let mut revocation = Revocation::default();
                let mut rows = conn
                    .query(
                        "WITH RECURSIVE tree(id) AS (
                            SELECT value FROM json_each(?1)
                            UNION SELECT j.id FROM jobs j JOIN tree t ON j.parent_job_id = t.id
                         ) SELECT id FROM tree",
                        (roots_json.as_str(),),
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    revocation.jobs.push(row.text(0)?);
                }
                drop(rows);
                for job in &revocation.jobs {
                    if openings.suspend(job) && !launchable.contains(job) {
                        launchable.push(job.clone());
                    }
                }
                // WHY: a launch inserts its run without the resolution seeing it unless both write one
                // row. Writing the job row here and in `insert_launch_run` makes the later commit re-run.
                conn.execute(
                    "UPDATE jobs SET updated_at = ?2 WHERE id IN (SELECT value FROM json_each(?1))",
                    (
                        serde_json::to_string(&launchable).expect("job ids serialize"),
                        now,
                    ),
                )
                .await?;
                let jobs = serde_json::to_string(&revocation.jobs).expect("job ids serialize");
                let jobs = jobs.as_str();

                let mut rows = conn
                    .query(
                        "SELECT id, run_id FROM turns
                          WHERE job_id IN (SELECT value FROM json_each(?1)) AND run_id IS NOT NULL
                            AND (state = 'running' OR (state = 'cancelled' AND end_reason = ?2))",
                        (jobs, reason),
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    revocation.turns.push((row.text(0)?, row.text(1)?));
                }
                drop(rows);
                let mut rows = conn
                    .query(
                        format!(
                            "SELECT r.id, r.job_id, r.status = 'starting' OR {work}
                               FROM runs r JOIN jobs j ON j.id = r.job_id
                              WHERE r.job_id IN (SELECT value FROM json_each(?1))
                                AND (r.status IN ('starting', 'live')
                                     OR r.id IN (SELECT value FROM json_each(?2)))",
                            work = super::process_lifetime::WORK_IN_PROCESS_SQL,
                        ),
                        (jobs, registered.as_str()),
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    revocation.runs.push(RevokedRun {
                        run: row.text(0)?,
                        job: row.text(1)?,
                        in_flight: row.i64(2)? != 0,
                    });
                }
                drop(rows);

                let mut forwards = crate::authorization::prompts::MootedForwards::default();
                let mut rows = conn
                    .query(
                        "SELECT DISTINCT t.job_id FROM prompts p JOIN turns t ON t.id = p.turn_id
                          WHERE t.job_id IN (SELECT value FROM json_each(?1))
                            AND p.response IS NULL AND p.withdrawn_at IS NULL AND p.background = 0",
                        (jobs,),
                    )
                    .await?;
                let mut prompting = Vec::new();
                while let Some(row) = rows.next().await? {
                    prompting.push(row.text(0)?);
                }
                drop(rows);
                let cause = match resolution {
                    crate::transitions::Resolution::Merged => {
                        cairn_core_base::handoff::WithdrawalCause::IssueMerged
                    }
                    crate::transitions::Resolution::Closed => {
                        cairn_core_base::handoff::WithdrawalCause::IssueClosed
                    }
                    crate::transitions::Resolution::Done => {
                        cairn_core_base::handoff::WithdrawalCause::IssueDone
                    }
                };
                for job in &prompting {
                    let (_, mooted) = crate::authorization::prompts::withdraw_job_prompts_conn(
                        conn,
                        job,
                        cause,
                        now,
                        &process_state,
                    )
                    .await?;
                    forwards.extend(mooted);
                }

                let mut rows = conn
                    .query(
                        concat!(
                            "UPDATE turns SET state = 'cancelled', end_reason = ?2, ended_at = ?3, updated_at = ?3
                          WHERE job_id IN (SELECT value FROM json_each(?1))
                            AND ",
                            cairn_db::live_turn_sql!("turns"),
                            "
                         RETURNING id"
                        ),
                        (jobs, reason, now),
                    )
                    .await?;
                let mut cancelled = Vec::new();
                while let Some(row) = rows.next().await? {
                    cancelled.push(row.text(0)?);
                }
                drop(rows);
                cancelled_turns_written(conn, &cancelled).await?;

                let mut rows = conn
                    .query(
                        "SELECT DISTINCT run_id, job_id FROM agent_waits
                          WHERE job_id IN (SELECT value FROM json_each(?1))
                            AND state IN ('pending', 'resolving')",
                        (jobs,),
                    )
                    .await?;
                let mut waiting_runs = std::collections::BTreeSet::new();
                let mut waiting_jobs = std::collections::BTreeSet::new();
                while let Some(row) = rows.next().await? {
                    waiting_runs.insert(row.text(0)?);
                    waiting_jobs.insert(row.text(1)?);
                }
                drop(rows);
                for run in waiting_runs {
                    crate::runs::durable_suspend::cancel_run_waits_conn(
                        conn,
                        &run,
                        reason,
                        chrono::Utc::now().timestamp_millis(),
                    )
                    .await?;
                }

                conn.execute(
                    "DELETE FROM suppressed_wakes
                      WHERE job_id IN (SELECT value FROM json_each(?1))
                        AND source_kind = ?2 AND delivered_at IS NULL",
                    (jobs, crate::orchestrator::wakes::SOURCE_KIND_REFUSED_RESULT),
                )
                .await?;

                conn.execute(
                    "UPDATE sessions SET status = 'closed', terminal_reason = ?2, closed_at = ?3, updated_at = ?3
                      WHERE job_id IN (SELECT value FROM json_each(?1)) AND status != 'closed'",
                    (
                        jobs,
                        cairn_workflow::advancement::SessionCloseReason::from(resolution).as_str(),
                        now,
                    ),
                )
                .await?;
                let mut rows = conn
                    .query(
                        "UPDATE jobs SET status = 'cancelled', completed_at = ?2, updated_at = ?2
                          WHERE id IN (SELECT value FROM json_each(?1))
                            AND status NOT IN ('complete', 'completed', 'failed', 'cancelled', 'skipped')
                         RETURNING id",
                        (jobs, now),
                    )
                    .await?;
                let mut ended = Vec::new();
                while let Some(row) = rows.next().await? {
                    ended.push(row.text(0)?);
                }
                drop(rows);
                for job in &ended {
                    let _ = cairn_db::stored_status::notifications::job_status_written(
                        conn,
                        job,
                        "cancelled",
                    )
                    .await?;
                }
                if mode == RevokeRoots::Archive {
                    conn.execute(
                        "UPDATE jobs SET status = 'cancelled', completed_at = ?2, updated_at = ?2
                          WHERE id IN (SELECT value FROM json_each(?1))
                            AND status IN ('complete', 'completed', 'failed', 'skipped')",
                        (roots_json.as_str(), now),
                    )
                    .await?;
                }
                conn.execute(
                    "UPDATE runs SET exit_reason = ?2
                      WHERE job_id IN (SELECT value FROM json_each(?1)) AND status IN ('starting', 'live')",
                    (jobs, reason),
                )
                .await?;
                let mut rows = conn
                    .query(
                        "SELECT id FROM jobs
                          WHERE id IN (SELECT value FROM json_each(?1)) AND head_turn = 'running'",
                        (jobs,),
                    )
                    .await?;
                let mut heading = Vec::new();
                while let Some(row) = rows.next().await? {
                    heading.push(row.text(0)?);
                }
                drop(rows);
                for job in &heading {
                    let _ = cairn_db::stored_status::jobs::set_no_turn_running(conn, job, now)
                        .await?;
                }
                cairn_attention::wakes::provider_limits::cancel_provider_limit_holds_for_jobs_conn(
                    conn, jobs, now,
                )
                .await?;
                conn.on_commit(cairn_db::admission_hint::evidence_changed);
                Ok((revocation, forwards, waiting_jobs))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    openings.settle(true);
    for job in &waiting_jobs {
        crate::runs::batches::call_batches::announce(orch, job);
    }
    forwards.deliver(orch, db).await;
    if mode == RevokeRoots::Archive {
        let cancelled = db
            .query_all(
                "SELECT id FROM jobs
                  WHERE id IN (SELECT value FROM json_each(?1)) AND status = 'cancelled'",
                (roots_json,),
                |row| row.text(0),
            )
            .await
            .map_err(|error| error.to_string())?;
        revocation.not_cancelled = roots
            .iter()
            .filter(|job| !cancelled.contains(job))
            .cloned()
            .collect();
    }
    for revoked in &revocation.runs {
        if !is_resolution_response(orch, &revoked.run, response_run_id) {
            orch.write_stops.raise(&revoked.run);
        }
    }
    for job in &revocation.jobs {
        orch.fleet
            .cancel_job_requests(job, crate::fleet::resolution_cancel_cause(resolution));
    }
    Ok(revocation)
}

fn is_resolution_response(orch: &Orchestrator, run: &str, response_run_id: Option<&str>) -> bool {
    response_run_id == Some(run) || orch.resolution_responses.lock().unwrap().contains_key(run)
}

pub(crate) fn settle_revoked_calls(
    orch: &Orchestrator,
    revocation: &Revocation,
    resolution: crate::transitions::Resolution,
    response_run_id: Option<&str>,
) -> Vec<String> {
    let reason = resolution_exit_reason(resolution);
    let mut errors = Vec::new();
    for (turn, run) in &revocation.turns {
        if is_resolution_response(orch, run, response_run_id) {
            continue;
        }
        orch.write_stops.raise(run);
        if let Err(error) = settle_unanswered_calls(
            orch,
            run,
            turn,
            InterruptCause::Resolution {
                exit_reason: reason.to_string(),
            },
        ) {
            errors.push(error);
        }
    }
    errors
}

pub(crate) fn retain_resolution_responses(
    orch: &Orchestrator,
    revocation: &Revocation,
    resolution: crate::transitions::Resolution,
    response_run_id: Option<&str>,
) -> Vec<RevokedRun> {
    let mut runs: Vec<RevokedRun> = Vec::new();
    for revoked in &revocation.runs {
        if is_resolution_response(orch, &revoked.run, response_run_id) {
            orch.resolution_responses
                .lock()
                .unwrap()
                .insert(revoked.run.clone(), Some(resolution));
            crate::backends::stdin::arm_terminal_handoff(&orch.process_state, &revoked.run);
            continue;
        }
        if !runs.iter().any(|run| run.run == revoked.run) {
            runs.push(revoked.clone());
        }
    }
    runs
}

pub(crate) const RESOLUTION_KILL_CONCURRENCY: usize = 16;

pub(crate) fn end_resolution_runs(
    orch: &Orchestrator,
    runs: &[String],
    resolution: crate::transitions::Resolution,
) -> Vec<(String, String)> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    if runs.is_empty() {
        return Vec::new();
    }
    let next = AtomicUsize::new(0);
    let failures = Mutex::new(Vec::new());
    let workers = runs.len().min(RESOLUTION_KILL_CONCURRENCY);
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| loop {
                let index = next.fetch_add(1, Ordering::Relaxed);
                let Some(run) = runs.get(index) else {
                    break;
                };
                #[cfg(any(test, feature = "test-utils"))]
                if let Some(error) = resolution_kill_gate::pass(run) {
                    failures.lock().unwrap().push((run.clone(), error));
                    continue;
                }
                if let Err(error) = finish_resolution_run(orch, run, resolution) {
                    failures.lock().unwrap().push((run.clone(), error));
                }
            });
        }
    });
    failures.into_inner().unwrap()
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod resolution_kill_gate {
    use std::collections::HashMap;
    use std::sync::{Arc, Condvar, Mutex, OnceLock};
    use std::time::Duration;

    #[derive(Default)]
    struct State {
        open: bool,
        failure: Option<String>,
        reached: usize,
    }

    #[derive(Default)]
    pub struct Gate {
        state: Mutex<State>,
        changed: Condvar,
    }

    impl Gate {
        pub fn release(&self) {
            self.state.lock().unwrap().open = true;
            self.changed.notify_all();
        }

        pub fn fail(&self, error: &str) {
            let mut state = self.state.lock().unwrap();
            state.failure = Some(error.to_string());
            state.open = true;
            drop(state);
            self.changed.notify_all();
        }

        pub fn wait_reached(&self, count: usize, timeout: Duration) -> bool {
            let state = self.state.lock().unwrap();
            let (state, _) = self
                .changed
                .wait_timeout_while(state, timeout, |state| state.reached < count)
                .unwrap();
            state.reached >= count
        }

        fn pass(&self) -> Option<String> {
            let mut state = self.state.lock().unwrap();
            state.reached += 1;
            self.changed.notify_all();
            while !state.open {
                state = self.changed.wait(state).unwrap();
            }
            state.failure.clone()
        }
    }

    fn gates() -> &'static Mutex<HashMap<String, Arc<Gate>>> {
        static GATES: OnceLock<Mutex<HashMap<String, Arc<Gate>>>> = OnceLock::new();
        GATES.get_or_init(Default::default)
    }

    pub fn hold(runs: impl IntoIterator<Item = String>) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        let mut gates = gates().lock().unwrap();
        for run in runs {
            gates.insert(run, gate.clone());
        }
        gate
    }

    pub(super) fn pass(run: &str) -> Option<String> {
        let gate = gates().lock().unwrap().get(run).cloned()?;
        gate.pass()
    }
}

pub(crate) fn end_processes_of_cancelled_jobs(
    orch: &Orchestrator,
    jobs: &[String],
) -> (usize, Vec<String>) {
    let mut ended = 0;
    let mut errors = Vec::new();
    for run in orch.process_state.run_ids() {
        if !job_id_for_run(orch, &run).is_some_and(|job| jobs.contains(&job)) {
            continue;
        }
        orch.write_stops.raise(&run);
        match kill_session_with_reason(orch, &run, "user_stop", TerminalPolicy::Finalize) {
            Ok(()) => ended += 1,
            Err(error) => errors.push(format!("run {run}: {error}")),
        }
    }
    (ended, errors)
}

pub fn finish_resolution_response(orch: &Orchestrator, run_id: &str) -> bool {
    let Some(Some(resolution)) = orch.resolution_responses.lock().unwrap().remove(run_id) else {
        return false;
    };
    if let Err(error) = finish_resolution_run(orch, run_id, resolution) {
        log::warn!("Resolution response cleanup pending for {run_id}: {error}");
    }
    true
}

pub fn finish_resolution_run(
    orch: &Orchestrator,
    run_id: &str,
    resolution: crate::transitions::Resolution,
) -> Result<(), String> {
    orch.resolution_responses.lock().unwrap().remove(run_id);
    orch.write_stops.raise(run_id);
    cleanup_inline_commands(orch, run_id);
    kill_session_with_reason(
        orch,
        run_id,
        resolution_exit_reason(resolution),
        TerminalPolicy::Keep,
    )
}

pub(super) fn finish_resolution_run_launch_locked(
    orch: &Orchestrator,
    run_id: &str,
    resolution: crate::transitions::Resolution,
    launch: std::sync::MutexGuard<'_, ()>,
) -> Result<(), String> {
    let exit_reason = resolution_exit_reason(resolution);
    orch.resolution_responses.lock().unwrap().remove(run_id);
    orch.write_stops.raise(run_id);
    if orch.has_terminal_completion_claim(run_id) {
        return teardown_process(orch, run_id, TerminalPolicy::Keep, exit_reason);
    }
    cleanup_inline_commands(orch, run_id);
    set_exit_reason(orch, run_id, exit_reason)?;
    teardown_process(orch, run_id, TerminalPolicy::Keep, exit_reason)?;
    let completion_claimed = orch.has_terminal_completion_claim(run_id);
    drop(launch);
    if !completion_claimed {
        let _ = super::finalize::finalize_killed_run(
            orch,
            run_id,
            RunStatus::Exited,
            kill_cut_off_reason(exit_reason),
        );
    }
    Ok(())
}

fn descendant_running_run_ids_for_job(orch: &Orchestrator, job_id: &str) -> Vec<String> {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|e| e.to_string())?;
        db.read(|conn| {
            Box::pin(async move {
                let descendant_job_ids = find_descendant_job_ids(conn, &job_id).await?;
                if descendant_job_ids.is_empty() {
                    return Ok(Vec::new());
                }
                get_running_runs_for_jobs(conn, &descendant_job_ids).await
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
    .unwrap_or_default()
}

fn job_exists(orch: &Orchestrator, job_id: &str) -> Result<bool, String> {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|error| error.to_string())?;
        db.query_opt_text("SELECT id FROM jobs WHERE id = ?1", (job_id,))
            .await
            .map(|row| row.is_some())
            .map_err(|error| error.to_string())
    })
}

fn cancel_provider_holds(orch: &Orchestrator, job_id: &str) -> Result<(), String> {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|error| error.to_string())?;
        cairn_attention::wakes::provider_limits::cancel_provider_limit_holds_for_job(&db, &job_id)
            .await
    })
}

#[doc(hidden)]
pub fn cancel_open_input_and_live_turns_for_job(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<(), String> {
    let launch_lock = orch.job_launch_lock(job_id);
    let _guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    cancel_provider_holds(orch, job_id)?;
    orch.job_openings().withdraw(job_id);
    let claimed_turns = serde_json::to_string(&orch.terminal_completion_turn_ids())
        .map_err(|error| error.to_string())?;
    let orch = orch.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id)
            .await
            .map_err(|e| e.to_string())?;
        let process_state = orch.process_state.clone();
        let forwards = db
            .write(|conn| {
                let job_id = job_id.clone();
                let claimed_turns = claimed_turns.clone();
                let process_state = process_state.clone();
                Box::pin(async move {
                    let now = chrono::Utc::now().timestamp();
                    let (_, forwards) = crate::authorization::prompts::withdraw_job_prompts_conn(
                        conn,
                        &job_id,
                        cairn_core_base::handoff::WithdrawalCause::OperatorStop,
                        now,
                        &process_state,
                    )
                    .await?;
                    let mut permission_runs = conn
                        .query(
                            concat!(
                                "SELECT DISTINCT pr.run_id FROM permission_requests pr
                                 WHERE pr.job_id = ?1 AND pr.status = 'pending' AND ",
                                cairn_db::batch_fence_permission_sql!()
                            ),
                            (job_id.as_str(),),
                        )
                        .await?;
                    let mut runs = Vec::new();
                    while let Some(row) = permission_runs.next().await? {
                        runs.push(row.text(0)?);
                    }
                    drop(permission_runs);
                    for run_id in runs {
                        crate::authorization::handoff::stop_batch_permissions_conn(
                            conn,
                            &run_id,
                            now,
                            cairn_core_base::handoff::WithdrawalCause::OperatorStop,
                        )
                        .await?;
                    }
                    let mut rows = conn
                        .query(
                            concat!(
                                "UPDATE turns
                         SET state = 'cancelled', ended_at = ?1, updated_at = ?1
                         WHERE job_id = ?2 AND ",
                                cairn_db::live_turn_sql!("turns"),
                                "
                           AND id NOT IN (SELECT value FROM json_each(?3))
                         RETURNING id"
                            ),
                            (now, job_id.as_str(), claimed_turns.as_str()),
                        )
                        .await?;
                    let mut cancelled = Vec::new();
                    while let Some(row) = rows.next().await? {
                        cancelled.push(row.text(0)?);
                    }
                    drop(rows);
                    cancelled_turns_written(conn, &cancelled).await?;
                    for turn_id in &cancelled {
                        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                            conn,
                            turn_id,
                            cairn_db::stored_status::jobs::HeadTurn::Idle,
                            now,
                        )
                        .await?;
                    }
                    conn.on_commit(cairn_db::admission_hint::evidence_changed);
                    Ok(forwards)
                })
            })
            .await
            .map_err(|e| e.to_string())?;
        forwards.deliver(&orch, &db).await;
        Ok(())
    })
}

async fn cancelled_turns_written(
    conn: &cairn_core_base::storage::TrackedConnection,
    turn_ids: &[String],
) -> cairn_core_base::storage::DbResult<()> {
    use cairn_db::stored_status::notifications as stored;
    for turn_id in turn_ids {
        crate::orchestrator::attention_push::revert_turn_deliveries_conn(
            conn,
            turn_id,
            crate::orchestrator::attention_push::TurnDelivery::Unknown,
        )
        .await?;
        let _ = stored::turn_state_written(conn, turn_id, stored::FailureOwner::Operator).await?;
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StopReason {
    OperatorStop,
    Replacement,
    Park(GoalPauseOwner),
    Message,
}

impl StopReason {
    fn pause_intent(&self) -> PauseIntent {
        PauseIntent::Stake(match self {
            Self::OperatorStop | Self::Replacement | Self::Message => GoalPause::Interrupted,
            Self::Park(owner) => GoalPause::Owned(owner.clone()),
        })
    }

    fn ends_session_work(&self) -> bool {
        matches!(self, Self::OperatorStop | Self::Replacement)
    }

    fn interrupt_cause(&self) -> cairn_models::interface::session::InterruptCause {
        match self {
            Self::OperatorStop | Self::Replacement | Self::Message => {
                cairn_models::interface::session::InterruptCause::OperatorStop
            }
            Self::Park(_) => cairn_models::interface::session::InterruptCause::DurablePark,
        }
    }
}

pub fn stop_session_internal(
    orch: &Orchestrator,
    run_id: &str,
    reason: StopReason,
) -> Result<(), String> {
    let intent = reason.pause_intent();
    stop_session_with_pause_intent(orch, run_id, reason, intent, false, None)
}

fn replacement_head_matches(
    orch: &Orchestrator,
    run_id: &str,
    expected_turn_id: &str,
) -> Result<bool, String> {
    let Some(job_id) = job_id_for_run(orch, run_id) else {
        return Ok(false);
    };
    run_db_blocking({
        let dbs = orch.db.clone();
        let (run_id, expected) = (run_id.to_string(), expected_turn_id.to_string());
        move || async move {
            let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|error| error.to_string())?;
            let head = cairn_core_base::jobs::queries::get_head_turn_for_job(&db, &job_id)
                .await
                .map_err(|error| error.to_string())?;
            Ok(head.is_some_and(|head| {
                head.id == expected && head.run_id.as_deref() == Some(run_id.as_str())
            }))
        }
    })
}

#[doc(hidden)]
pub fn stop_session_with_confirmed_call_settlement(
    orch: &Orchestrator,
    run_id: &str,
    expected_turn_id: Option<&str>,
) -> Result<(), String> {
    if let Some(expected) = expected_turn_id {
        let job_id = job_id_for_run(orch, run_id)
            .ok_or_else(|| "Replacement run has no owning job".to_string())?;
        let lock = orch.job_launch_lock(&job_id);
        let _guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if !replacement_head_matches(orch, run_id, expected)? {
            return Err("Replacement canonical head changed before descendant stop".into());
        }
    }
    let mut failures = Vec::new();
    for child in child_run_ids_for_run(orch, run_id) {
        if let Err(error) = stop_session_with_confirmed_call_settlement(orch, &child, None) {
            failures.push(error);
        }
    }
    let reason = StopReason::Replacement;
    if let Err(error) = stop_session_with_pause_intent(
        orch,
        run_id,
        reason.clone(),
        reason.pause_intent(),
        true,
        expected_turn_id,
    ) {
        failures.push(error);
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("; "))
    }
}

fn stop_session_with_pause_intent(
    orch: &Orchestrator,
    run_id: &str,
    reason: StopReason,
    intent: PauseIntent,
    require_call_settlement: bool,
    expected_turn_id: Option<&str>,
) -> Result<(), String> {
    // WHY: a send waiting for agy holds the launch lock this stop needs, so the stop is raised first.
    if reason == StopReason::OperatorStop {
        orch.process_state.note_stop_requested(run_id);
    }
    let job_id = job_id_for_run(orch, run_id);
    let launch_lock = job_id.as_deref().map(|id| orch.job_launch_lock(id));
    let (identity, owner, turn_id) = {
        let _guard = launch_lock
            .as_ref()
            .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
        let identity = orch.process_state.capture_process_identity(run_id);
        let owner = identity
            .as_ref()
            .and_then(|identity| orch.process_state.capture_turn_owner_for_identity(identity));
        if orch.has_terminal_completion_claim(run_id) {
            return if require_call_settlement {
                Err(format!(
                    "Run {run_id} is still settling its terminal completion"
                ))
            } else {
                Ok(())
            };
        }
        let mut turn_id = owner
            .as_ref()
            .map(|owner| owner.turn_id().to_string())
            .or_else(|| active_turn_id_for_run(orch, run_id));
        if let Some(expected) = expected_turn_id {
            if turn_id
                .as_deref()
                .is_some_and(|current| current != expected)
            {
                return Err("Replacement head changed before stop captured ownership".into());
            }
            let matches_head = replacement_head_matches(orch, run_id, expected)?;
            if !matches_head {
                return Err("Replacement canonical head changed before stop".into());
            }
            turn_id = Some(expected.to_string());
        }
        (identity, owner, turn_id)
    };
    let mut settlement_error = None;
    let mut settle_active_turn = |orch: &Orchestrator, run_id: &str| {
        if let Some(turn_id) = turn_id.as_deref() {
            let settled = if require_call_settlement {
                settle_unanswered_calls(orch, run_id, turn_id, InterruptCause::UserStop).map(|_| ())
            } else {
                settle_live_turn_calls(orch, Some(run_id), turn_id, TurnSettlement::UserStop)
            };
            if let Err(error) = settled {
                log::warn!("Failed to settle stopped turn's tool calls for {run_id}: {error}");
                settlement_error = Some(error);
            }
        }
    };
    match &reason {
        StopReason::OperatorStop | StopReason::Replacement => {
            if let Some(job_id) = job_id_for_run(orch, run_id) {
                cancel_provider_holds(orch, &job_id)?;
            }
            cancel_owned_waits_for_run(orch, run_id, ExternalStop::Operator);
            settle_active_turn(orch, run_id);
        }
        StopReason::Message => settle_active_turn(orch, run_id),
        StopReason::Park(_) => {}
    }
    let settle_turn = !matches!(reason, StopReason::Park(_));
    let guard = launch_lock
        .as_ref()
        .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
    if orch.has_terminal_completion_claim(run_id) {
        return if require_call_settlement {
            Err(format!(
                "Run {run_id} acquired terminal completion ownership during settlement"
            ))
        } else {
            Ok(())
        };
    }
    if match identity.as_ref() {
        Some(identity) => {
            !orch.process_state.is_process_identity_current(identity)
                || owner.as_ref().map_or_else(
                    || orch.process_state.get_current_turn_id(run_id).is_some(),
                    |owner| !orch.process_state.is_turn_owner_current(owner),
                )
        }
        None => orch
            .process_state
            .capture_process_identity(run_id)
            .is_some(),
    } {
        return if reason.ends_session_work() {
            Err(format!(
                "Run {run_id} changed ownership while Stop was settling tool calls; retry Stop"
            ))
        } else {
            Ok(())
        };
    }
    let turn_change = if settle_turn && (!require_call_settlement || settlement_error.is_none()) {
        match turn_id
            .as_deref()
            .map(|turn_id| settle_live_turn_outcome(orch, turn_id, TurnSettlement::UserStop))
            .transpose()
        {
            Ok(change) => change.flatten(),
            Err(error) => {
                log::warn!("Failed to durably settle stopped turn for {run_id}: {error}");
                None
            }
        }
    } else {
        None
    };
    let disposed = (!require_call_settlement || settlement_error.is_none())
        && (!settle_turn
            || owner.as_ref().is_none_or(|owner| {
                turn_state(orch, owner.turn_id())
                    .and_then(|state| state.parse::<TurnState>().ok())
                    .is_some_and(|state| state.is_terminal())
            }));
    if disposed {
        if let Some(owner) = owner.as_ref() {
            if !orch.process_state.retire_turn_accounting_if_owned(owner) {
                drop(guard);
                if let Some(change) = turn_change {
                    let _ = orch.services.emitter.emit("db-change", change);
                }
                return Err(format!(
                    "Run {run_id} changed ownership before Stop could retire accounting"
                ));
            }
        }
    } else {
        log::warn!("Run {run_id} could not durably stop its captured turn; interrupting without releasing ownership");
    }

    if let Err(e) = crate::backends::stdin::send_interrupt(
        &orch.process_state,
        run_id,
        intent,
        reason.interrupt_cause(),
    ) {
        if e.starts_with("Process not found:") {
            log::warn!(
                "Run {} missing from process map during stop; reconciling stale DB state",
                run_id
            );
        } else if reason.ends_session_work() {
            log::warn!(
                "Failed to send interrupt to run {}; falling back to hard termination: {}",
                run_id,
                e
            );
            drop(guard);
            if let Some(change) = turn_change {
                let _ = orch.services.emitter.emit("db-change", change);
            }
            let killed =
                kill_session_with_reason(orch, run_id, "user_stop", TerminalPolicy::Finalize);
            return killed.and_then(|()| {
                if require_call_settlement {
                    settlement_error.map_or(Ok(()), Err)
                } else {
                    Ok(())
                }
            });
        } else {
            log::warn!(
                "Failed to send interrupt to run {}; preserving its warm state and its work: {}",
                run_id,
                e
            );
        }
    }

    let warmed = disposed
        && match owner.as_ref() {
            Some(owner) => orch.process_state.transition_to_warm_if_owned(owner),
            None => identity.as_ref().is_some_and(|identity| {
                orch.process_state.transition_to_warm_if_untracked(identity)
                    || orch.process_state.is_warm(run_id)
            }),
        };
    drop(guard);
    if warmed && settle_turn {
        if let Some(owner) = owner.as_ref() {
            super::finalize::tell_turn_settled(orch, run_id, owner.turn_id());
        }
    }
    if let Some(change) = turn_change {
        let _ = orch.services.emitter.emit("db-change", change);
    }

    if reason.ends_session_work() {
        cleanup_inline_commands(orch, run_id);
        if let Some(job_id) = job_id_for_run(orch, run_id) {
            let cause = match reason {
                StopReason::Replacement => {
                    cairn_fleet::execution_lifetime::CancelCause::MessageEdited
                }
                _ => cairn_fleet::execution_lifetime::CancelCause::JobStopped,
            };
            let cancelled = orch.fleet.cancel_job_requests(&job_id, cause);
            if cancelled > 0 {
                log::info!("stop cancelled {cancelled} in-flight batch(es) for job {job_id}");
            }
            if reason == StopReason::OperatorStop {
                let orch = orch.clone();
                cairn_common::task::spawn(async move {
                    crate::execution::checks::requests::cancel_requests_of_stopped_job(
                        &orch, &job_id,
                    )
                    .await;
                });
            }
        }
    }

    if !disposed {
        return Err(settlement_error.unwrap_or_else(|| {
            format!("Run {run_id} was interrupted but its turn could not be durably settled")
        }));
    }
    if warmed {
        publish_retained_turn_idle(orch, run_id);
        log::info!(
            "Run {} interrupted and transitioned to warm state",
            &run_id[..run_id.len().min(8)]
        );
    } else if identity.is_none() {
        log::warn!(
            "Run {} not found in process map after interrupt",
            &run_id[..run_id.len().min(8)]
        );
        if matches!(
            run_status(orch, run_id).as_deref(),
            Some("starting" | "live" | "running" | "idle")
        ) {
            let _ = set_exit_reason(orch, run_id, "user_stop");
            if let Err(error) = transition_owned_run(orch, run_id, RunStatus::Exited) {
                log::warn!("Failed to finalize stopped stale run {}: {}", run_id, error);
            }
            crate::execution::jobs::on_call_run_finalized(orch, run_id);
            crate::execution::jobs::replacement::retire_held_for_terminal_run(orch, run_id);
            let _ = orch
                .services
                .emitter
                .emit("run-completed", serde_json::json!(run_id));
            let _ = orch.run_completions.send(run_id.to_string());
        }
    }

    if reason == StopReason::OperatorStop {
        if let Some(job_id) = job_id_for_run(orch, run_id) {
            orch.pr().merge_inputs_changed(orch, &job_id);
        }
    }
    Ok(())
}

fn cleanup_inline_commands(orch: &Orchestrator, run_id: &str) {
    for child in orch.pty_state.take_inline_commands(run_id) {
        if let Ok(mut child) = child.lock() {
            let _ = child.kill();
            let _ = child.try_wait();
        }
    }
}

fn cleanup_job_terminals(orch: &Orchestrator, run_id: &str) {
    let job_id = job_id_for_run(orch, run_id);
    let Some(job_id) = job_id else {
        return;
    };

    finalize_job_terminals(orch, &job_id);
}

pub(crate) fn finalize_job_terminals(orch: &Orchestrator, job_id: &str) -> usize {
    running_terminals_for_job(orch, job_id)
        .into_iter()
        .filter(|(_terminal_id, session_id)| {
            match cairn_core_base::storage::run_db_blocking(|| {
                orch.callbacks().stop_terminal_by_session(orch, session_id)
            }) {
                Ok(_) => true,
                Err(error) => {
                    log::warn!("failed to finalize terminal {session_id} of job {job_id}: {error}");
                    false
                }
            }
        })
        .count()
}

pub fn kill_session(orch: &Orchestrator, run_id: &str) -> Result<(), String> {
    kill_session_with_reason(orch, run_id, "user_stop", TerminalPolicy::Finalize)
}

pub(crate) const PROVIDER_SILENCE_RECOVERY_EXIT_REASON: &str = "provider_silence_recovery";
#[doc(hidden)]
pub const WATCHDOG_ARM_FAILED_EXIT_REASON: &str = "watchdog_arm_failed";
pub(crate) const OPERATOR_COMPACT_EXIT_REASON: &str = "operator_compact";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalPolicy {
    Finalize,
    Keep,
}

pub(super) fn teardown_process(
    orch: &Orchestrator,
    run_id: &str,
    terminals: TerminalPolicy,
    exit_reason: &str,
) -> Result<(), String> {
    if !super::finalize::release_process_admission(orch, run_id) {
        return Err(format!(
            "could not durably record provider admission release for run {run_id}"
        ));
    }
    let is_idle = orch
        .process_state
        .get_occupancy(run_id)
        .map(|o| matches!(o, crate::agent_process::process::RunOccupancy::Idle))
        .unwrap_or(false);

    if !is_idle {
        let _ = crate::backends::stdin::send_interrupt_before_kill(
            &orch.process_state,
            run_id,
            exit_reason,
        );

        std::thread::sleep(std::time::Duration::from_millis(100));
    }

    if terminals == TerminalPolicy::Finalize {
        cleanup_inline_commands(orch, run_id);
        cleanup_job_terminals(orch, run_id);
    }

    let handle = {
        let mut processes = orch
            .process_state
            .processes
            .lock()
            .unwrap_or_else(|poisoned| {
                log::error!(
                    "Process registry lock was poisoned while killing run {}; recovering to finalize it",
                    &run_id[..run_id.len().min(8)]
                );
                poisoned.into_inner()
            });
        let handle = processes.remove(run_id);
        orch.process_state.processes.clear_poison();
        handle
    };

    if let Some(handle) = handle {
        if let Some(thread) = handle.pooled_thread.as_ref() {
            thread.release();
            log::info!(
                "Released pooled Codex thread {} for run {}",
                thread.thread_id(),
                &run_id[..run_id.len().min(8)]
            );
        }
        let require_reap =
            resolution_for_exit_reason(exit_reason).is_some() || handle.profile_lease.is_some();
        let pending = match handle.child.lock() {
            Ok(mut child_guard) => {
                if let Some(mut child) = child_guard.take() {
                    crate::agent_process::process::graceful_stop(&mut *child);
                    if require_reap && !matches!(child.try_wait(), Ok(Some(_))) {
                        *child_guard = Some(child);
                        true
                    } else {
                        log::info!("Killed process for run {}", &run_id[..run_id.len().min(8)]);
                        false
                    }
                } else {
                    false
                }
            }
            Err(_) => require_reap,
        };
        if pending {
            orch.process_state
                .processes
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .register(run_id.to_string(), handle);
            return Err(format!(
                "process exit not confirmed for run {run_id}; cleanup pending"
            ));
        }
    }

    Ok(())
}

pub fn kill_session_with_reason(
    orch: &Orchestrator,
    run_id: &str,
    exit_reason: &str,
    terminals: TerminalPolicy,
) -> Result<(), String> {
    kill_session_with_reason_inner(orch, run_id, exit_reason, terminals, None)
}

pub(crate) fn kill_session_with_reason_launch_locked(
    orch: &Orchestrator,
    run_id: &str,
    exit_reason: &str,
    terminals: TerminalPolicy,
    locked_job_id: &str,
) -> Result<(), String> {
    kill_session_with_reason_inner(orch, run_id, exit_reason, terminals, Some(locked_job_id))
}

pub(crate) fn kill_session_if(
    orch: &Orchestrator,
    run_id: &str,
    exit_reason: &str,
    terminals: TerminalPolicy,
    still_owed: impl FnOnce() -> bool,
) -> Result<bool, String> {
    let launch_lock = job_id_for_run(orch, run_id).map(|id| orch.job_launch_lock(&id));
    let guard = launch_lock
        .as_ref()
        .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
    if orch.has_terminal_completion_claim(run_id) || !still_owed() {
        return Ok(false);
    }
    set_exit_reason(orch, run_id, exit_reason)?;
    // WHY: the process leaves the registry under the launch lock, so no newer turn can start on it and be ended too.
    teardown_process(orch, run_id, terminals, exit_reason)?;
    drop(guard);
    finalize_torn_down_run(orch, run_id, exit_reason, None)?;
    Ok(true)
}

fn kill_session_with_reason_inner(
    orch: &Orchestrator,
    run_id: &str,
    exit_reason: &str,
    terminals: TerminalPolicy,
    locked_job_id: Option<&str>,
) -> Result<(), String> {
    let job_id = job_id_for_run(orch, run_id);
    let launch_lock = job_id
        .as_deref()
        .filter(|id| Some(*id) != locked_job_id)
        .map(|id| orch.job_launch_lock(id));
    let guard = launch_lock
        .as_ref()
        .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
    if orch.has_terminal_completion_claim(run_id) {
        drop(guard);
        return teardown_process(orch, run_id, terminals, exit_reason);
    }
    if exit_reason == RUNNER_SHUTDOWN_EXIT_REASON {
        run_db_blocking({
            let dbs = orch.db.clone();
            let run_id = run_id.to_string();
            move || async move {
                let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                    .await
                    .map_err(|error| error.to_string())?;
                db.write(|conn| {
                    let run_id = run_id.clone();
                    Box::pin(async move {
                        conn.execute(
                            "UPDATE runs SET exit_reason = ?2 WHERE id = ?1 AND status IN ('starting', 'live')",
                            (run_id.as_str(), RUNNER_SHUTDOWN_EXIT_REASON),
                        ).await?;
                        crate::runs::queries::settle_stranded_turns(
                            conn, &run_id, crate::runs::queries::StaleRunSettlement::HostRestart,
                            chrono::Utc::now().timestamp(),
                        ).await?;
                        Ok(())
                    })
                }).await.map_err(|error| error.to_string())
            }
        })?;
    }
    set_exit_reason(orch, run_id, exit_reason)?;
    drop(guard);
    #[cfg(any(test, feature = "test-utils"))]
    super::watchdog_recovery::test_hooks::reach(
        &orch.db.local,
        super::watchdog_recovery::test_hooks::Seam::ExitReasonRecorded,
    );
    teardown_process(orch, run_id, terminals, exit_reason)?;
    let guard = launch_lock
        .as_ref()
        .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
    let completion_claimed = orch.has_terminal_completion_claim(run_id);
    drop(guard);
    if completion_claimed {
        return Ok(());
    }
    finalize_torn_down_run(orch, run_id, exit_reason, locked_job_id)
}

fn finalize_torn_down_run(
    orch: &Orchestrator,
    run_id: &str,
    exit_reason: &str,
    locked_job_id: Option<&str>,
) -> Result<(), String> {
    let final_status = if matches!(
        exit_reason,
        "crash"
            | PROVIDER_SILENCE_RECOVERY_EXIT_REASON
            | crate::runs::outage::RUNNER_OUTAGE_RECOVERY
            | WATCHDOG_ARM_FAILED_EXIT_REASON
    ) {
        RunStatus::Crashed
    } else {
        RunStatus::Exited
    };

    if matches!(
        exit_reason,
        PROVIDER_SILENCE_RECOVERY_EXIT_REASON | crate::runs::outage::RUNNER_OUTAGE_RECOVERY
    ) {
        super::finalize_run_for_recovery(orch, run_id, final_status)?;
    } else if exit_reason == OPERATOR_COMPACT_EXIT_REASON {
        super::finalize_run_for_operator_compact(orch, run_id, final_status, locked_job_id)?;
    } else {
        let finalized = super::finalize::finalize_killed_run(
            orch,
            run_id,
            final_status,
            kill_cut_off_reason(exit_reason),
        );
        if exit_reason == RUNNER_SHUTDOWN_EXIT_REASON {
            finalized?;
        }
    }

    Ok(())
}

pub(crate) fn kill_cut_off_reason(exit_reason: &str) -> Option<TurnEndReason> {
    match exit_reason {
        PROVIDER_SILENCE_RECOVERY_EXIT_REASON => Some(TurnEndReason::WatchdogRecovery),
        crate::runs::outage::RUNNER_OUTAGE_RECOVERY => Some(TurnEndReason::RunnerOutageRecovery),
        "user_stop" | "provider_change" => Some(TurnEndReason::UserStop),
        "issue_merged" => Some(TurnEndReason::IssueMerged),
        "issue_closed" => Some(TurnEndReason::IssueClosed),
        "issue_done" => Some(TurnEndReason::IssueDone),
        RUNNER_SHUTDOWN_EXIT_REASON => Some(TurnEndReason::HostRestart),
        CODEX_POOLED_INTERRUPT_UNCONFIRMED_EXIT_REASON => {
            Some(TurnEndReason::CodexPooledInterruptUnconfirmed)
        }
        CODEX_POOLED_RESUME_FAILED_EXIT_REASON => Some(TurnEndReason::CodexPooledResumeFailed),
        _ => None,
    }
}

pub const RUNNER_SHUTDOWN_EXIT_REASON: &str = "runner_shutdown";

pub const CODEX_POOLED_INTERRUPT_UNCONFIRMED_EXIT_REASON: &str =
    "codex_pooled_interrupt_unconfirmed";

pub const CODEX_POOLED_RESUME_FAILED_EXIT_REASON: &str = "codex_pooled_resume_failed";

pub const CODEX_POOLED_RESUME_DEFERRED_EXIT_REASON: &str = "codex_pooled_resume_deferred";

#[derive(Debug, Default, PartialEq, Eq)]
pub struct HostShutdownStops {
    pub stopped: usize,
    pub failed: usize,
    pub timed_out: usize,
}

pub async fn stop_agents_for_host_shutdown(
    orch: &Orchestrator,
    budget: std::time::Duration,
) -> HostShutdownStops {
    stop_agents_with_shutdown_bookkeeping(orch, budget, true).await
}

pub async fn stop_agents_for_workspace_teardown(
    orch: &Orchestrator,
    budget: std::time::Duration,
) -> HostShutdownStops {
    stop_agents_with_shutdown_bookkeeping(orch, budget, false).await
}

async fn stop_agents_with_shutdown_bookkeeping(
    orch: &Orchestrator,
    budget: std::time::Duration,
    force_children: bool,
) -> HostShutdownStops {
    const PROCESS_RESERVE: std::time::Duration = std::time::Duration::from_millis(500);
    let deadline = tokio::time::Instant::now() + budget;
    let bookkeeping_deadline = if force_children {
        deadline - PROCESS_RESERVE.min(budget)
    } else {
        deadline
    };
    let mut outcome = HostShutdownStops::default();
    let mut children: Vec<_> = orch
        .process_state
        .processes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .iter()
        .map(|(run_id, handle)| (run_id.clone(), handle.child.clone(), false))
        .collect();

    let total = children.len();
    let mut stops = tokio::task::JoinSet::new();
    for (run_id, _, _) in &children {
        let orch = orch.clone();
        let run_id = run_id.clone();
        stops.spawn_blocking(move || {
            kill_session_with_reason(
                &orch,
                &run_id,
                RUNNER_SHUTDOWN_EXIT_REASON,
                TerminalPolicy::Finalize,
            )
            .map_err(|error| (run_id, error))
        });
    }

    let mut collect = Box::pin(async {
        while let Some(joined) = stops.join_next().await {
            match joined {
                Ok(Ok(())) => outcome.stopped += 1,
                Ok(Err((run_id, error))) => {
                    outcome.failed += 1;
                    log::warn!("host shutdown normal stop failed for run {run_id}: {error}");
                }
                Err(join_error) => {
                    outcome.failed += 1;
                    log::warn!("host shutdown agent stop panicked: {join_error}");
                }
            }
        }
        outcome.failed
    });
    let first_phase = tokio::time::timeout_at(bookkeeping_deadline, &mut collect).await;
    if force_children && !matches!(first_phase, Ok(0)) {
        let process_only = async {
            // WHY: Running blocking stop tasks cannot be cancelled. Keep using their
            // original child slots, even if a normal stop has since removed the registry entry.
            while !children.is_empty() {
                children.retain_mut(|(run_id, slot, signalled)| {
                    let mut slot = match slot.try_lock() {
                        Ok(slot) => slot,
                        Err(std::sync::TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
                        Err(std::sync::TryLockError::WouldBlock) => return true,
                    };
                    let Some(child) = slot.as_mut() else {
                        return false;
                    };
                    if matches!(child.try_wait(), Ok(Some(_))) {
                        *slot = None;
                        return false;
                    }
                    if !*signalled {
                        match child.kill() {
                            Ok(()) => {
                                *signalled = true;
                                log::warn!("host shutdown force-signalled registered child for run {run_id}");
                            }
                            Err(error) => {
                                log::warn!("host shutdown could not signal registered child for run {run_id}: {error}");
                                return false;
                            }
                        }
                    }
                    true
                });
                if !children.is_empty() {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            }
        };

        if first_phase.is_err() {
            let _ = tokio::join!(
                tokio::time::timeout_at(deadline, &mut collect),
                tokio::time::timeout_at(deadline, process_only),
            );
        } else {
            let _ = tokio::time::timeout_at(deadline, process_only).await;
        }
        for (run_id, _, _) in children {
            log::warn!("host shutdown did not confirm registered child exit for run {run_id}");
        }
    }

    drop(collect);
    outcome.timed_out = total - outcome.stopped - outcome.failed;
    outcome
}

#[cfg(test)]
mod replacement_stop_tests {
    use super::*;

    #[tokio::test]
    async fn stopping_a_job_cancels_the_open_yield_but_keeps_its_predecessor() {
        let db = cairn_core_base::storage::migrated_test_db("stop-open-yield").await;
        cairn_core_base::storage::history_pack::testing::seed_fixture_execution(
            &db,
            "stop-open-yield",
        )
        .await;
        db.execute_script(
            "UPDATE turns SET state = 'yielded' WHERE id IN ('turn-1', 'turn-2');
             UPDATE turns SET predecessor_id = 'turn-1' WHERE id = 'turn-2';
             UPDATE jobs SET current_turn_id = 'turn-2' WHERE id = 'job-1';",
        )
        .await
        .unwrap();
        let orch = super::super::warm_completion_tests::test_orchestrator(db);
        let db = orch.db.local.clone();
        tokio::task::spawn_blocking(move || {
            cancel_open_input_and_live_turns_for_job(&orch, "job-1")
        })
        .await
        .unwrap()
        .unwrap();
        for (turn, state) in [("turn-1", "yielded"), ("turn-2", "cancelled")] {
            assert_eq!(
                db.query_opt_text("SELECT state FROM turns WHERE id = ?1", (turn,))
                    .await
                    .unwrap()
                    .as_deref(),
                Some(state)
            );
        }
    }

    #[tokio::test]
    async fn changed_head_rejects_before_stopping_descendants() {
        let db =
            cairn_core_base::storage::migrated_test_db("replacement-stale-stop-descendants").await;
        cairn_core_base::storage::history_pack::testing::seed_fixture_execution(
            &db,
            "replacement-stale-stop",
        )
        .await;
        db.execute_script(
            "UPDATE jobs SET current_turn_id='turn-2' WHERE id='job-1';
             INSERT INTO jobs(id,parent_job_id,project_id,status,created_at,updated_at)
             VALUES ('child','job-1','p','running',1,1);
             INSERT INTO sessions(id,job_id,status,created_at,updated_at)
             VALUES ('child-session','child','active',1,1);
             INSERT INTO runs(id,job_id,session_id,project_id,status,created_at,updated_at)
             VALUES ('child-run','child','child-session','p','starting',1,1);
             INSERT INTO turns(id,job_id,session_id,run_id,sequence,state,created_at,updated_at)
             VALUES ('child-turn','child','child-session','child-run',1,'running',1,1);
             UPDATE jobs SET current_session_id='child-session',current_turn_id='child-turn'
             WHERE id='child';",
        )
        .await
        .unwrap();
        let orch = super::super::warm_completion_tests::test_orchestrator(db);
        let stopped = orch.clone();
        let result = tokio::task::spawn_blocking(move || {
            stop_session_with_confirmed_call_settlement(&stopped, "run-1", Some("turn-1"))
        })
        .await
        .unwrap();
        assert!(result
            .unwrap_err()
            .contains("head changed before descendant stop"));
        let state = orch.db.local.query_opt(
            "SELECT t.state,r.status FROM turns t JOIN runs r ON r.id=t.run_id WHERE t.id='child-turn'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        ).await.unwrap().unwrap();
        assert_eq!(state, ("running".into(), "starting".into()));
    }
}
