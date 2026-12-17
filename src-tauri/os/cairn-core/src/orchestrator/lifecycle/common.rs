//! Shared lifecycle primitives: turn/run state transitions, id-keyed lookups,
//! and small db-change helpers. Sliced verbatim from the former single-file
//! `lifecycle.rs`; the module overview lives on the `lifecycle` facade.

use crate::models::{RunStatus, TurnEndReason, TurnState};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{run_db_blocking, DbError};

fn transition_error(
    entity: &'static str,
    id: &str,
    from: impl Into<String>,
    to: impl Into<String>,
    reason: impl Into<String>,
) -> String {
    crate::transitions::TransitionError {
        entity,
        id: id.to_string(),
        from: from.into(),
        to: to.into(),
        reason: reason.into(),
    }
    .to_string()
}

fn db_internal(message: impl Into<String>) -> DbError {
    DbError::internal(message.into())
}

pub(super) fn apply_turn_outcome(
    orch: &Orchestrator,
    turn_id: &str,
    outcome: TurnState,
    end_reason: Option<TurnEndReason>,
) -> Result<(), String> {
    let change = settle_turn_outcome(orch, turn_id, outcome, end_reason, FailureOwner::Operator)?;
    let _ = orch.services.emitter.emit("db-change", change);
    Ok(())
}

pub(crate) use cairn_db::stored_status::notifications::FailureOwner;

/// Settle without publishing: an ownership handoff publishes only after releasing
/// launch authority, so notification callbacks cannot reenter the launch lock.
/// `failure_owner` says who answers a failure this writes: the operator, or an
/// automatic retry the caller claims next.
pub(super) fn settle_turn_outcome(
    orch: &Orchestrator,
    turn_id: &str,
    outcome: TurnState,
    end_reason: Option<TurnEndReason>,
    failure_owner: FailureOwner,
) -> Result<serde_json::Value, String> {
    if !matches!(
        outcome,
        TurnState::Complete | TurnState::Failed | TurnState::Cancelled
    ) {
        return Err(transition_error(
            "turn",
            turn_id,
            "unknown",
            outcome.to_string(),
            "apply_turn_outcome only accepts Complete, Failed, or Cancelled",
        ));
    }

    let turn_id = turn_id.to_string();
    let outcome_str = outcome.to_string();
    let end_reason = end_reason.map(|reason| reason.to_string());
    let change = run_db_blocking({
        let dbs = orch.db.clone();
        move || async move {
            let db = cairn_core_base::routing::owning_db_for_turn(&dbs, &turn_id)
                .await
                .map_err(|e| e.to_string())?;
            db.write(|conn| {
                let turn_id = turn_id.clone();
                let outcome_str = outcome_str.clone();
                let end_reason = end_reason.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT state
                         FROM turns
                         WHERE id = ?1",
                            (turn_id.as_str(),),
                        )
                        .await?;
                    let current_str = cairn_core_base::storage::next_text(&mut rows, 0).await?;
                    let Some(current_str) = current_str else {
                        return Err(db_internal(transition_error(
                            "turn",
                            &turn_id,
                            "unknown",
                            outcome_str,
                            "turn not found",
                        )));
                    };

                    let from: TurnState = current_str.parse().map_err(|_| {
                        db_internal(transition_error(
                            "turn",
                            &turn_id,
                            current_str.clone(),
                            outcome_str.clone(),
                            format!("unparseable current state: {}", current_str),
                        ))
                    })?;

                    let outcome: TurnState = outcome_str.parse().map_err(db_internal)?;
                    if from == outcome {
                        return Ok(());
                    }
                    if from.is_terminal()
                        && !matches!(
                            (&from, &outcome),
                            (TurnState::Yielded, TurnState::Cancelled)
                        )
                    {
                        return Err(db_internal(transition_error(
                            "turn",
                            &turn_id,
                            from.to_string(),
                            outcome.to_string(),
                            "turn already terminal",
                        )));
                    }

                    match (&from, &outcome) {
                        (TurnState::Running, _) => {}
                        (TurnState::Pending, TurnState::Failed | TurnState::Cancelled) => {}
                        (TurnState::Yielded, TurnState::Cancelled) => {}
                        _ => {
                            return Err(db_internal(transition_error(
                                "turn",
                                &turn_id,
                                from.to_string(),
                                outcome.to_string(),
                                format!("invalid transition: {:?} -> {:?}", from, outcome),
                            )));
                        }
                    }

                    if outcome == TurnState::Complete {
                        crate::execution::checks_turn_end::request_checks_for_completed_turn(
                            conn, &turn_id,
                        )
                        .await?;
                    }

                    let now = chrono::Utc::now().timestamp();
                    conn.execute(
                        "UPDATE turns
                     SET state = ?1,
                         end_reason = ?2,
                         ended_at = ?3,
                         updated_at = ?3
                     WHERE id = ?4",
                        (
                            outcome.to_string().as_str(),
                            end_reason.as_deref(),
                            now,
                            turn_id.as_str(),
                        ),
                    )
                    .await?;
                    let _ = cairn_db::stored_status::notifications::turn_state_written(
                        conn,
                        &turn_id,
                        failure_owner,
                    )
                    .await?;
                    let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                        conn,
                        &turn_id,
                        cairn_db::stored_status::jobs::HeadTurn::Idle,
                        chrono::Utc::now().timestamp(),
                    )
                    .await?;
                    conn.on_commit(cairn_db::admission_hint::evidence_changed);
                    Ok(())
                })
            })
            .await
            .map_err(|e| e.to_string())?;
            Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "update").await)
        }
    })?;
    Ok(change)
}

pub(crate) fn interrupt_turn(
    orch: &Orchestrator,
    turn_id: &str,
    end_reason: Option<TurnEndReason>,
) -> Result<(), String> {
    let change = settle_turn_interruption(orch, turn_id, end_reason, FailureOwner::Operator)?;
    let _ = orch.services.emitter.emit("db-change", change);
    Ok(())
}

pub(super) fn settle_turn_interruption(
    orch: &Orchestrator,
    turn_id: &str,
    end_reason: Option<TurnEndReason>,
    failure_owner: FailureOwner,
) -> Result<serde_json::Value, String> {
    let turn_id = turn_id.to_string();
    let end_reason = end_reason.map(|reason| reason.to_string());
    let change = run_db_blocking({
        let dbs = orch.db.clone();
        move || async move {
            let db = cairn_core_base::routing::owning_db_for_turn(&dbs, &turn_id)
                .await
                .map_err(|e| e.to_string())?;
            db.write(|conn| {
                let turn_id = turn_id.clone();
                let end_reason = end_reason.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT state
                         FROM turns
                         WHERE id = ?1",
                            (turn_id.as_str(),),
                        )
                        .await?;
                    let current_str = cairn_core_base::storage::next_text(&mut rows, 0).await?;
                    let Some(current_str) = current_str else {
                        return Err(db_internal(transition_error(
                            "turn",
                            &turn_id,
                            "unknown",
                            "interrupted",
                            "turn not found",
                        )));
                    };

                    let from: TurnState = current_str.parse().map_err(|_| {
                        db_internal(transition_error(
                            "turn",
                            &turn_id,
                            current_str.clone(),
                            "interrupted",
                            format!("unparseable current state: {}", current_str),
                        ))
                    })?;

                    if from == TurnState::Interrupted {
                        return Ok(());
                    }
                    if from.is_terminal() {
                        return Err(db_internal(transition_error(
                            "turn",
                            &turn_id,
                            from.to_string(),
                            "interrupted",
                            "turn already terminal",
                        )));
                    }
                    if from != TurnState::Running {
                        return Err(db_internal(transition_error(
                            "turn",
                            &turn_id,
                            from.to_string(),
                            "interrupted",
                            "can only interrupt a running turn",
                        )));
                    }

                    let now = chrono::Utc::now().timestamp();
                    conn.execute(
                        "UPDATE turns
                     SET state = 'interrupted',
                         end_reason = ?1,
                         ended_at = ?2,
                         updated_at = ?2
                     WHERE id = ?3",
                        (end_reason.as_deref(), now, turn_id.as_str()),
                    )
                    .await?;
                    // A crash or provider failure the unowned-running sweep
                    // will continue is owed, not yet the operator's.
                    let failure_owner = match failure_owner {
                        FailureOwner::Operator => {
                            super::unowned_running::failure_owner_at_write(conn, &turn_id).await?
                        }
                        owed => owed,
                    };
                    let _ = cairn_db::stored_status::notifications::turn_state_written(
                        conn,
                        &turn_id,
                        failure_owner,
                    )
                    .await?;
                    let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                        conn,
                        &turn_id,
                        cairn_db::stored_status::jobs::HeadTurn::Idle,
                        chrono::Utc::now().timestamp(),
                    )
                    .await?;
                    conn.on_commit(cairn_db::admission_hint::evidence_changed);
                    Ok(())
                })
            })
            .await
            .map_err(|e| e.to_string())?;
            Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "update").await)
        }
    })?;
    Ok(change)
}

/// Route a run-status transition to the run's owning database and apply it
/// through `transitions::transition_run`, from the synchronous lifecycle paths.
pub(super) fn transition_owned_run(
    orch: &Orchestrator,
    run_id: &str,
    to: RunStatus,
) -> Result<RunStatus, String> {
    let run_id = run_id.to_string();
    let dbs = orch.db.clone();
    let emitter = orch.services.emitter.clone();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
            .await
            .map_err(|e| e.to_string())?;
        crate::transitions::transition_run(&db, &run_id, to, &*emitter)
            .await
            .map_err(|e| e.to_string())
    })
}

pub(crate) fn set_exit_reason(
    orch: &Orchestrator,
    run_id: &str,
    reason: &str,
) -> Result<(), String> {
    let run_id = run_id.to_string();
    let reason = reason.to_string();
    run_db_blocking({
        let dbs = orch.db.clone();
        move || async move {
            let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())?;
            db.write(|conn| {
                let run_id = run_id.clone();
                let reason = reason.clone();
                Box::pin(async move {
                    let now = chrono::Utc::now().timestamp();
                    conn.execute(
                        "UPDATE runs
                     SET exit_reason = ?1,
                         updated_at = ?2
                     WHERE id = ?3
                       AND COALESCE(exit_reason, '') != 'runner_shutdown'",
                        (reason.as_str(), now, run_id.as_str()),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .map_err(|e| e.to_string())
        }
    })
}

#[derive(Clone, Copy)]
pub(super) enum TextColumn {
    Required,
    Optional,
}

pub(super) fn blocking_text_lookup(
    orch: &Orchestrator,
    key: &str,
    query: &'static str,
    column: TextColumn,
) -> Option<String> {
    // Shared id-keyed read helper: the key is a self-routing run/turn/job id, so
    // parse its team prefix to the owning database in O(1) (CAIRN-2210) instead
    // of scanning every open database. A team id whose replica is not open routes
    // to an Err, which collapses to None below — exactly as the old scan returned
    // None when no open database carried the row.
    let dbs = orch.db.clone();
    let key = key.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::routing_db_for_id(&dbs, &key)
            .await
            .map_err(|e| e.to_string())?;
        db.read(move |conn| {
            Box::pin(async move {
                let mut rows = conn.query(query, (key.as_str(),)).await?;
                match column {
                    TextColumn::Required => cairn_core_base::storage::next_text(&mut rows, 0).await,
                    TextColumn::Optional => {
                        cairn_core_base::storage::next_opt_text(&mut rows, 0).await
                    }
                }
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
    .ok()
    .flatten()
}

pub(super) fn current_turn_id_for_run(orch: &Orchestrator, run_id: &str) -> Option<String> {
    blocking_text_lookup(
        orch,
        run_id,
        "SELECT id
         FROM turns
         WHERE run_id = ?1
         ORDER BY sequence DESC
         LIMIT 1",
        TextColumn::Optional,
    )
}

pub(super) fn run_exit_reason(orch: &Orchestrator, run_id: &str) -> Option<String> {
    blocking_text_lookup(
        orch,
        run_id,
        "SELECT exit_reason FROM runs WHERE id = ?1",
        TextColumn::Optional,
    )
}

pub(super) fn turn_end_reason(orch: &Orchestrator, turn_id: &str) -> Option<String> {
    blocking_text_lookup(
        orch,
        turn_id,
        "SELECT end_reason FROM turns WHERE id = ?1",
        TextColumn::Optional,
    )
}

pub fn turn_state(orch: &Orchestrator, turn_id: &str) -> Option<String> {
    blocking_text_lookup(
        orch,
        turn_id,
        "SELECT state
         FROM turns
         WHERE id = ?1",
        TextColumn::Required,
    )
}

pub(super) fn active_turn_id_for_run(orch: &Orchestrator, run_id: &str) -> Option<String> {
    orch.process_state
        .get_current_turn_id(run_id)
        .or_else(|| current_turn_id_for_run(orch, run_id))
}

/// The turn a run is serving right now: the process's live turn, else the run's
/// newest turn while it is still `running` (a failure path that reads before the
/// turn is settled). A warm run outlives its turns, so a finished turn is never
/// the answer: a failure to admit the next turn belongs to no turn yet.
pub(crate) fn live_turn_id_for_run(orch: &Orchestrator, run_id: &str) -> Option<String> {
    orch.process_state.get_current_turn_id(run_id).or_else(|| {
        blocking_text_lookup(
            orch,
            run_id,
            "SELECT id
             FROM turns
             WHERE run_id = ?1 AND state = 'running'
             ORDER BY sequence DESC
             LIMIT 1",
            TextColumn::Optional,
        )
    })
}

pub(super) fn host_shutdown_in_progress(orch: &Orchestrator, run_id: &str) -> bool {
    blocking_text_lookup(
        orch,
        run_id,
        "SELECT exit_reason FROM runs WHERE id = ?1",
        TextColumn::Optional,
    )
    .as_deref()
        == Some(super::stop::RUNNER_SHUTDOWN_EXIT_REASON)
}

pub(super) fn run_status(orch: &Orchestrator, run_id: &str) -> Option<String> {
    blocking_text_lookup(
        orch,
        run_id,
        "SELECT status
         FROM runs
         WHERE id = ?1",
        TextColumn::Optional,
    )
}

pub(super) fn job_id_for_run(orch: &Orchestrator, run_id: &str) -> Option<String> {
    blocking_text_lookup(
        orch,
        run_id,
        "SELECT job_id
         FROM runs
         WHERE id = ?1
           AND job_id IS NOT NULL",
        TextColumn::Optional,
    )
}
