use crate::agent_process::process::{JobPauseState, ProcessIdentity, ProcessTurnOwner};
use crate::execution::jobs::GoalReconciliation;
use crate::models::{CodexRetryTerminal, RunStatus, TurnEndReason, TurnState};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{run_db_blocking, DbError, DbResult, RowExt, TrackedConnection};

use super::common::*;
use super::review_push::{emit_for_turn_end, spawn_checks_settled_edge, spawn_turn_end_checks};
use super::turn_end_tail::{TailClock, TailOrder, TailReport};

pub fn warm_provider_held_run(orch: &Orchestrator, run_id: &str) -> bool {
    let warmed = orch.process_state.transition_to_warm(run_id);
    if let Some(job_id) = job_id_for_run(orch, run_id) {
        if let Err(error) = crate::execution::advancement::recompute_job(orch, &job_id) {
            log::error!("Failed to recompute yielded job {job_id}: {error}");
        }
    }
    warmed
}

pub fn transition_to_warm_state(
    orch: &Orchestrator,
    run_id: &str,
    end_reason: Option<TurnEndReason>,
) -> bool {
    let Some(identity) = orch.process_state.capture_process_identity(run_id) else {
        return false;
    };
    let owner = orch
        .process_state
        .capture_turn_owner_for_identity(&identity);
    transition_owned_completion_to_warm(
        orch,
        &identity,
        owner.as_ref(),
        Some((TurnState::Complete, end_reason)),
    )
}

pub fn transition_owned_completion_to_warm(
    orch: &Orchestrator,
    identity: &ProcessIdentity,
    owner: Option<&ProcessTurnOwner>,
    outcome: Option<(TurnState, Option<TurnEndReason>)>,
) -> bool {
    let entered = std::time::Instant::now();
    if let (Some(owner), Some((TurnState::Complete, _))) = (owner, outcome.as_ref()) {
        if orch.process_state.is_turn_owner_current(owner)
            && turn_state(orch, owner.turn_id()).as_deref() == Some("running")
        {
            super::set_aside_calls_open_at_turn_end(orch, identity.run_id(), owner.turn_id());
        }
    }
    let Some(job_id) = release_completion(
        orch,
        identity,
        owner,
        outcome,
        FailureOwner::Operator,
        OweTail::Yes,
    ) else {
        return false;
    };
    let run_id = identity.run_id();
    let turn_id = owner.map(|owner| owner.turn_id());
    let order = TailOrder::settled_now(run_id, job_id.clone(), turn_id);
    let settled_at = order.settled_at;
    #[cfg(any(test, feature = "test-utils"))]
    super::watchdog_recovery::test_hooks::reach(
        &orch.db.local,
        super::watchdog_recovery::test_hooks::Seam::BeforeWarmTurnEnd,
    );
    log::info!(
        "Run {} transitioned to warm state (process retained for potential follow-up)",
        &run_id[..run_id.len().min(8)]
    );
    orch.turn_end_tails.submit(orch, order);
    let after_settle = settled_at.elapsed();
    let mut released = crate::resume_timing::ResumeTimingEvent::new("turn_end_reader_released");
    released.run_id = Some(run_id);
    released.job_id = job_id.as_deref();
    released.turn_id = turn_id;
    released.reason = Some("reader");
    released.step_us = Some(after_settle.as_micros());
    released.duration_us = Some(entered.elapsed().as_micros());
    released.emit();
    #[cfg(any(test, feature = "test-utils"))]
    orch.turn_end_tails.record_reader_release(after_settle);
    true
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OweTail {
    Yes,
    No,
}

pub fn release_owned_completion(
    orch: &Orchestrator,
    identity: &ProcessIdentity,
    owner: Option<&ProcessTurnOwner>,
    outcome: Option<(TurnState, Option<TurnEndReason>)>,
    failure_owner: FailureOwner,
) -> bool {
    release_completion(orch, identity, owner, outcome, failure_owner, OweTail::No).is_some()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessAfterTurn {
    Kept,
    Stopped,
}

// WHY: the caller holds the job's launch lock from the moment the process turns idle until this
// returns; without that hold a message can start on the process being stopped and be lost with it.
pub(crate) fn stop_process_launch_locked(orch: &Orchestrator, run_id: &str) -> bool {
    #[cfg(any(test, feature = "test-utils"))]
    super::test_hooks::reach(
        &orch.db.local,
        super::test_hooks::Seam::BeforeIdleProcessStops,
    );
    // WHY: the stop gives up when the admission release cannot be written, and the process then
    // stays registered; the mark keeps every resume off it until a retried stop succeeds.
    orch.process_state.mark_retiring(run_id);
    release_and_stop_process(orch, run_id)
}

// WHY: idle is not enough once the lock is free: the process may since have served a newer prompt,
// so the caller says, under the lock, whether it is still the one it means to stop.
pub(crate) fn stop_process_if_idle(
    orch: &Orchestrator,
    run_id: &str,
    still_meant: impl FnOnce() -> bool,
) {
    let launch_lock = job_id_for_run(orch, run_id).map(|job_id| orch.job_launch_lock(&job_id));
    let _launch_guard = launch_lock
        .as_ref()
        .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
    if orch.process_state.is_warm(run_id) && still_meant() {
        stop_process_launch_locked(orch, run_id);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StoppedTurn {
    KeptByProcess,
    Failed,
    RunCrashed,
}

// WHY: a CLI can keep working on a refused request by itself, so its process must be gone before
// another provider takes the turn; when it cannot be stopped, it keeps the turn.
pub(crate) fn stop_process_then_fail_turn(
    orch: &Orchestrator,
    owner: &ProcessTurnOwner,
    reason: TurnEndReason,
    failure_owner: FailureOwner,
    exit_reason: &str,
) -> StoppedTurn {
    let run_id = owner.run_id();
    let turn_id = owner.turn_id();
    let launch_lock = job_id_for_run(orch, run_id).map(|job_id| orch.job_launch_lock(&job_id));
    let launch_guard = launch_lock
        .as_ref()
        .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
    if host_shutdown_in_progress(orch, run_id)
        || orch.has_terminal_completion_claim(run_id)
        || !orch.process_state.is_turn_owner_current(owner)
        || turn_state(orch, turn_id).as_deref() != Some("running")
        || orch
            .resolution_responses
            .lock()
            .unwrap()
            .contains_key(run_id)
    {
        return StoppedTurn::KeptByProcess;
    }
    if !orch
        .process_state
        .end_process_confirmed(owner.process_identity())
    {
        log::error!("Process of run {run_id} did not confirm its exit and keeps turn {turn_id}");
        return StoppedTurn::KeptByProcess;
    }
    if release_process_admission(orch, run_id) {
        orch.process_state.stop_and_remove(run_id);
    } else {
        // WHY: the process is dead whether or not its admission release could be written. Its handle
        // holds the claim, so it stays registered, idle and closed to resumes, until the reader's
        // end or the next resume writes the release.
        orch.process_state.mark_retiring(run_id);
        orch.process_state.transition_to_warm_if_owned(owner);
    }
    let settle = || {
        settle_turn_outcome(
            orch,
            turn_id,
            TurnState::Failed,
            Some(reason.clone()),
            failure_owner,
        )
    };
    let change = match settle().or_else(|_| settle()) {
        Ok(change) => change,
        Err(error) => {
            drop(launch_guard);
            log::error!("Cannot settle turn {turn_id} after stopping its process: {error}");
            finalize_run(orch, run_id, RunStatus::Crashed);
            return StoppedTurn::RunCrashed;
        }
    };
    // WHY: answered under the launch lock, so no resume can build its digest before the answers.
    super::settle_calls_cut_off_by_process_end(orch, run_id, turn_id, exit_reason);
    drop(launch_guard);
    tell_turn_settled(orch, run_id, turn_id);
    let _ = orch.services.emitter.emit("db-change", change);
    StoppedTurn::Failed
}

pub(super) fn release_running_turn(
    orch: &Orchestrator,
    owner: &ProcessTurnOwner,
    outcome: (TurnState, Option<TurnEndReason>),
    failure_owner: FailureOwner,
    process: ProcessAfterTurn,
) -> bool {
    let launch_lock =
        job_id_for_run(orch, owner.run_id()).map(|job_id| orch.job_launch_lock(&job_id));
    let _launch_guard = launch_lock
        .as_ref()
        .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
    let released = turn_state(orch, owner.turn_id()).as_deref() == Some("running")
        && release_completion_locked(
            orch,
            owner.process_identity(),
            Some(owner),
            Some(outcome),
            failure_owner,
            None,
            OweTail::No,
        );
    if released && process == ProcessAfterTurn::Stopped {
        stop_process_launch_locked(orch, owner.run_id());
    }
    released
}

fn release_completion(
    orch: &Orchestrator,
    identity: &ProcessIdentity,
    owner: Option<&ProcessTurnOwner>,
    outcome: Option<(TurnState, Option<TurnEndReason>)>,
    failure_owner: FailureOwner,
    owe_tail: OweTail,
) -> Option<Option<String>> {
    let job_id = job_id_for_run(orch, identity.run_id());
    release_completion_locked(
        orch,
        identity,
        owner,
        outcome,
        failure_owner,
        job_id.as_deref(),
        owe_tail,
    )
    .then_some(job_id)
}

fn release_completion_locked(
    orch: &Orchestrator,
    identity: &ProcessIdentity,
    owner: Option<&ProcessTurnOwner>,
    outcome: Option<(TurnState, Option<TurnEndReason>)>,
    failure_owner: FailureOwner,
    job_id: Option<&str>,
    owe_tail: OweTail,
) -> bool {
    let run_id = identity.run_id();
    let launch_lock = job_id.map(|job_id| orch.job_launch_lock(job_id));
    let launch_guard = launch_lock
        .as_ref()
        .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
    if host_shutdown_in_progress(orch, run_id)
        || orch.has_terminal_completion_claim(run_id)
        || !orch.process_state.is_process_identity_current(identity)
        || owner.is_some_and(|owner| {
            owner.process_identity() != identity || !orch.process_state.is_turn_owner_current(owner)
        })
    {
        return false;
    }
    let inserted = match (owe_tail, job_id, owner) {
        (OweTail::Yes, Some(job_id), Some(owner)) => {
            match super::turn_end_tail::record_owed(orch, owner.turn_id(), job_id, run_id) {
                Ok(inserted) => inserted.then(|| owner.turn_id()),
                Err(error) => {
                    log::error!(
                        "Cannot record the owed turn-end tail of turn {}: {error}",
                        owner.turn_id()
                    );
                    return false;
                }
            }
        }
        _ => None,
    };
    let roll_back = || {
        if let Some(turn_id) = inserted {
            super::turn_end_tail::delete_owed(orch, turn_id);
        }
    };
    let mut settled_turn = false;
    let change = if let (Some(owner), Some((state, reason))) = (owner, outcome) {
        let Some(current) = turn_state(orch, owner.turn_id()) else {
            log::error!("Cannot read completing turn {}", owner.turn_id());
            roll_back();
            return false;
        };
        let Ok(current) = current.parse::<TurnState>() else {
            log::error!(
                "Invalid state for completing turn {}: {current}",
                owner.turn_id()
            );
            roll_back();
            return false;
        };
        settled_turn = current.is_terminal() || state.is_terminal();
        if current.is_terminal() {
            None
        } else {
            let settled = if state == TurnState::Interrupted {
                settle_turn_interruption(orch, owner.turn_id(), reason, failure_owner)
            } else {
                settle_turn_outcome(orch, owner.turn_id(), state, reason, failure_owner)
            };
            match settled {
                Ok(change) => Some(change),
                Err(error) => {
                    log::error!("Cannot settle completing turn {}: {error}", owner.turn_id());
                    roll_back();
                    return false;
                }
            }
        }
    } else {
        None
    };
    let warmed = match owner {
        Some(owner) => orch.process_state.transition_to_warm_if_owned(owner),
        None => orch.process_state.transition_to_warm_if_untracked(identity),
    };
    if !warmed {
        roll_back();
    }
    drop(launch_guard);
    if !warmed {
        return false;
    }
    if let Some(owner) = owner {
        let settled = settled_turn
            || turn_state(orch, owner.turn_id())
                .and_then(|state| state.parse::<TurnState>().ok())
                .is_some_and(|state| state.is_terminal());
        if settled {
            tell_turn_settled(orch, run_id, owner.turn_id());
        }
    }
    if let Some(change) = change {
        let _ = orch.services.emitter.emit("db-change", change);
    }
    true
}

pub(super) fn tell_turn_settled(orch: &Orchestrator, run_id: &str, turn_id: &str) {
    orch.process_state
        .turn_settles
        .settle(run_id, turn_id, "turn_settled");
}

fn tail_still_owns_head(orch: &Orchestrator, job_id: &str, turn_id: Option<&str>) -> bool {
    let Some(turn_id) = turn_id else {
        return true;
    };
    let newer = run_db_blocking({
        let dbs = orch.db.clone();
        let (job_id, turn_id) = (job_id.to_string(), turn_id.to_string());
        move || async move {
            let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|error| error.to_string())?;
            db.query_opt_i64(
                crate::execution::jobs::lifecycle::NEWER_HEAD_SQL,
                (job_id, turn_id),
            )
            .await
            .map_err(|error| error.to_string())
        }
    });
    newer.ok().flatten() != Some(1)
}

fn job_status_is_terminal(orch: &Orchestrator, job_id: &str) -> bool {
    matches!(
        blocking_text_lookup(
            orch,
            job_id,
            "SELECT status FROM jobs WHERE id = ?1",
            TextColumn::Optional,
        )
        .as_deref(),
        Some("complete" | "failed" | "cancelled")
    )
}

fn tail_may_run(
    tail: &mut TailClock<'_>,
    orch: &Orchestrator,
    job_id: &str,
    turn_id: Option<&str>,
    step: &'static str,
) -> bool {
    if !tail.pending(step) || tail.is_superseded() {
        return false;
    }
    if tail_still_owns_head(orch, job_id, turn_id) {
        return true;
    }
    tail.supersede(step);
    false
}

#[doc(hidden)]
pub fn run_turn_end_tail(orch: &Orchestrator, order: &TailOrder) -> TailReport {
    let mut tail = TailClock::start(order);
    let run_id = order.run_id.as_str();
    let turn_id = order.turn_id.as_deref();
    if let Some(job_id) = order.job_id.as_deref() {
        tail.step(orch, "turn_end_checks", || {
            spawn_turn_end_checks(orch, job_id, turn_id);
            spawn_checks_settled_edge(orch, job_id);
        });
        let recomputed = tail.step(orch, "recompute", || {
            crate::execution::advancement::recompute_job(orch, job_id)
        });
        if let Some(Err(error)) = recomputed {
            log::error!("Failed to recompute job {job_id} after warm transition: {error}");
            if job_status_is_terminal(orch, job_id) {
                tail.fail_without_stopping("recompute");
            } else {
                tail.fail("recompute");
            }
        }
        tail.fallible_step(orch, "reduce_nodeless_child", || {
            reduce_nodeless_delegated_child(orch, job_id)
        });
        if tail_may_run(&mut tail, orch, job_id, turn_id, "missing_return")
            && !tail.fallible_step(orch, "missing_return", || {
                settle_missing_return(orch, job_id, run_id)
            })
        {
            tail.redo(&["recompute", "reduce_nodeless_child"]);
        }
        if tail_may_run(&mut tail, orch, job_id, turn_id, "missing_handoff") {
            tail.fallible_step(orch, "missing_handoff", || {
                settle_missing_handoff(orch, job_id, run_id)
            });
        }
        if tail_may_run(&mut tail, orch, job_id, turn_id, "operator_command_nudge") {
            tail.fallible_step(orch, "operator_command_nudge", || {
                turn_id.is_none_or(|turn_id| {
                    settle_operator_command_nudge(orch, job_id, run_id, turn_id)
                })
            });
        }
        if tail.pending("goal_reconcile") {
            let launch_lock = orch.job_launch_lock(job_id);
            let _launch_guard = launch_lock
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if tail_may_run(&mut tail, orch, job_id, turn_id, "goal_reconcile") {
                tail.step(orch, "goal_reconcile", || {
                    reconcile_warm_codex_goal_from_job(orch, run_id, job_id, turn_id)
                });
            }
        }
        // WHY: before the idle flush, which can start the next turn and move the job's head.
        if let Some(turn_id) = turn_id {
            tail.step(orch, "session_rollover", || {
                crate::execution::jobs::rollover::after_turn(orch, job_id, turn_id)
            });
        }
        tail.step(orch, "turn_end_emit", || emit_for_turn_end(orch, job_id));
        if tail_may_run(&mut tail, orch, job_id, turn_id, "idle_flush") {
            use crate::messages::delivery::TurnEndFlush;
            let flushed = tail.step(orch, "idle_flush", || {
                crate::messages::delivery::flush_pending_directs_after_turn(orch, run_id, turn_id)
            });
            match flushed {
                None | Some(Ok(TurnEndFlush::Done)) => {}
                Some(Ok(TurnEndFlush::Superseded)) => tail.supersede("idle_flush"),
                Some(Err(error)) => {
                    log::warn!("turn-end queued delivery flush failed: {error}");
                    tail.fail("idle_flush");
                }
            }
        }
    }
    tail.step(orch, "parent_resume", || {
        try_resume_delegated_parent(orch, run_id)
    });
    tail.step(orch, "completion_broadcast", || {
        let _ = orch.run_completions.send(run_id.to_string());
    });
    let reap = match order.job_id.as_deref() {
        Some(job_id) => tail_may_run(&mut tail, orch, job_id, turn_id, "call_child_reap"),
        None => true,
    };
    if reap {
        tail.step(orch, "call_child_reap", || {
            maybe_kill_completed_call_child(orch, run_id)
        });
    }
    tail.finish()
}

pub fn release_and_stop_process(orch: &Orchestrator, run_id: &str) -> bool {
    if orch
        .resolution_responses
        .lock()
        .unwrap()
        .contains_key(run_id)
    {
        return false;
    }
    if !release_process_admission(orch, run_id) {
        return false;
    }
    orch.process_state.stop_and_remove(run_id)
}

pub(crate) fn release_process_admission(orch: &Orchestrator, run_id: &str) -> bool {
    let Some(claim) = orch.process_state.admission_claim(run_id) else {
        return true;
    };
    let db = orch.db.local.clone();
    let workspace = claim.workspace_key.clone();
    let lane = run_db_blocking({
        let db = db.clone();
        let launch_key = claim.launch_key.clone();
        let workspace = workspace.clone();
        move || async move {
            cairn_core_base::storage::get_admission_request_by_launch_key(
                &db,
                &workspace,
                &launch_key,
            )
            .await
            .map(|request| request.map(|request| request.resource_lane))
            .map_err(|error| error.to_string())
        }
    })
    .ok()
    .flatten();
    let result = run_db_blocking(move || async move {
        cairn_core_base::storage::finish_admission_by_launch_key(
            &db,
            &claim.workspace_key,
            &claim.launch_key,
            &claim.owner,
            claim.generation,
            "released",
            None,
            chrono::Utc::now().timestamp(),
        )
        .await
        .map_err(|error| error.to_string())
    });
    if let Err(error) = result {
        log::error!("failed to release process admission for run {run_id}: {error}");
        return false;
    }
    let _ = orch.process_state.take_admission_claim(run_id);
    if workspace == "private-runtime" {
        if let Some(lane) = lane {
            crate::execution::jobs::promote_private_lane(orch, &lane);
        }
    }
    true
}

fn goal_reconciliation_for_job_status(status: &str) -> Option<GoalReconciliation> {
    match status {
        "complete" => Some(GoalReconciliation::Complete),
        "failed" | "cancelled" => Some(GoalReconciliation::Blocked),
        "blocked" => Some(GoalReconciliation::Paused(JobPauseState::Blocked)),
        "idle" => Some(GoalReconciliation::Paused(JobPauseState::Idle)),
        "pending" | "running" => Some(GoalReconciliation::Active),
        _ => None,
    }
}

fn watchdog_cut(orch: &Orchestrator, turn_id: &str) -> bool {
    blocking_text_lookup(
        orch,
        turn_id,
        "SELECT id FROM turns WHERE id = ?1 AND end_reason = 'watchdog_recovery'",
        TextColumn::Optional,
    )
    .is_some()
}

fn reconcile_warm_codex_goal_from_job(
    orch: &Orchestrator,
    run_id: &str,
    job_id: &str,
    turn_id: Option<&str>,
) {
    let Some(status) = blocking_text_lookup(
        orch,
        job_id,
        "SELECT status FROM jobs WHERE id = ?1",
        TextColumn::Optional,
    ) else {
        log::error!("Cannot reconcile Codex goal for job {job_id}: status unavailable");
        return;
    };
    let Some(goal_status) = goal_reconciliation_for_job_status(&status) else {
        log::error!("Cannot reconcile Codex goal for job {job_id}: unknown status {status}");
        return;
    };
    let recovery_continues = goal_status == GoalReconciliation::Active
        && turn_id.is_some_and(|turn| watchdog_cut(orch, turn));
    let reconciled = crate::execution::jobs::goal_intent_for_job(orch, job_id).and_then(|intent| {
        if recovery_continues {
            return crate::backends::stdin::reactivate_goal(
                &orch.process_state,
                run_id,
                None,
                crate::execution::jobs::JobRunnable::Unknown,
                intent,
            )
            .map(drop);
        }
        crate::backends::stdin::reconcile_goal(&orch.process_state, run_id, goal_status, intent)
    });
    if let Err(error) = reconciled {
        log::error!(
            "Failed to reconcile Codex goal for authoritative job {job_id} ({status} -> {goal_status:?}): {error}"
        );
        crate::orchestrator::session::insert_error_event(
            orch,
            run_id,
            None,
            &format!("Codex goal reconciliation failed for job status {status}: {error}"),
        );
    }
}

fn maybe_journal_call_result(orch: &Orchestrator, run_id: &str, job_id: Option<&str>) {
    let Some(job_id) = job_id else { return };
    let outcome = run_db_blocking({
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        let job_id = job_id.to_string();
        move || async move {
            let private = dbs.local.clone();
            let Some(link) = crate::workflow_journal::load_call_link(&private, &run_id).await?
            else {
                return Ok(false);
            };
            let owning = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .unwrap_or_else(|_| dbs.local.clone());
            let (result_json, jstatus) =
                match crate::artifacts::queries::contracted_return_artifact_data(&owning, &job_id)
                    .await
                {
                    Some(data) => (Some(data), crate::workflow_journal::JournalStatus::Success),
                    None => (None, crate::workflow_journal::JournalStatus::Failure),
                };
            crate::workflow_journal::store_entry(
                &private,
                &link.workflow_run_id,
                link.ordinal,
                &link.prompt_hash,
                result_json.as_deref(),
                jstatus,
            )
            .await?;
            crate::workflow_journal::delete_call_link(&private, &run_id).await?;
            Ok(true)
        }
    });
    if let Err(e) = outcome {
        log::warn!("Failed to journal workflow call result for run {run_id}: {e}");
    }
}

fn maybe_kill_completed_call_child(orch: &Orchestrator, run_id: &str) {
    let Some(job_id) = job_id_for_run(orch, run_id) else {
        return;
    };
    if !crate::execution::delegation::is_call_child(orch, &job_id) {
        return;
    }
    let head_state = blocking_text_lookup(
        orch,
        &job_id,
        "SELECT t.state FROM jobs j JOIN turns t ON t.id = j.current_turn_id WHERE j.id = ?1",
        TextColumn::Optional,
    );
    if matches!(
        head_state.as_deref(),
        Some("yielded") | Some("running") | Some("pending")
    ) {
        return;
    }
    log::info!(
        "Reaping completed call child run {} (call_complete): a one-shot call is never resumed",
        &run_id[..run_id.len().min(8)]
    );
    let reaper = orch.clone();
    let run_id = run_id.to_string();
    orch.spawn_detached(async move {
        if let Err(e) = crate::orchestrator::lifecycle::kill_session_with_reason(
            &reaper,
            &run_id,
            "call_complete",
            crate::orchestrator::lifecycle::TerminalPolicy::Finalize,
        ) {
            log::warn!("Failed to reap completed call child {}: {}", run_id, e);
        }
    });
}

fn reduce_nodeless_delegated_child(orch: &Orchestrator, job_id: &str) -> bool {
    match crate::execution::advancement::reduce_delegated_child_job(orch, job_id) {
        Ok(Some(status)) => log::info!(
            "Terminalized node-less delegated child job {} as {} (sweep-unreachable)",
            &job_id[..job_id.len().min(8)],
            status
        ),
        Ok(None) => {}
        Err(e) => {
            log::error!(
                "Failed to terminalize node-less delegated child job {job_id}: {e} — \
                 a suspended caller may be stranded"
            );
            return false;
        }
    }
    true
}

fn settle_missing_return(orch: &Orchestrator, job_id: &str, run_id: &str) -> bool {
    use crate::execution::delegation::MissingReturn;
    let short = &job_id[..job_id.len().min(8)];
    match crate::execution::delegation::settle_missing_return(orch, job_id, run_id) {
        Ok(MissingReturn::Asked) => {
            log::info!("Task {short} ended its turn without `return`; re-prompted it once");
            let _ = orch.services.emitter.emit(
                "db-change",
                serde_json::json!({"table": "messages", "action": "insert"}),
            );
            orch.notifier.emit_change("attention_pushes");
        }
        Ok(MissingReturn::Abandoned) => {
            log::info!("Task {short} ended without `return` after its re-prompt; failing it");
            #[cfg(test)]
            if orch
                .turn_end_tails
                .take_injected_failure("abandoned_recompute")
            {
                return false;
            }
            if let Err(e) = crate::execution::advancement::recompute_job(orch, job_id) {
                log::error!("Failed to recompute abandoned task {job_id}: {e}");
                return false;
            }
            return reduce_nodeless_delegated_child(orch, job_id);
        }
        Ok(MissingReturn::NotOwed | MissingReturn::AwaitingReply) => {}
        Err(error) => {
            log::warn!("Failed to settle task {short}'s missing `return`: {error}");
            return false;
        }
    }
    true
}

fn settle_operator_command_nudge(
    orch: &Orchestrator,
    job_id: &str,
    run_id: &str,
    turn_id: &str,
) -> bool {
    use crate::execution::operator_command_handoff::{
        settle_operator_command_handoff, CommandHandoff,
    };

    match settle_operator_command_handoff(orch, job_id, run_id, turn_id) {
        Ok(CommandHandoff::Nudged) => {
            log::info!("Queued operator command nudge for job {job_id}, turn {turn_id}");
            let _ = orch.services.emitter.emit(
                "db-change",
                serde_json::json!({"table": "messages", "action": "insert"}),
            );
            orch.notifier.emit_change("attention_pushes");
            true
        }
        Ok(CommandHandoff::NotApplicable) => true,
        Err(error) => {
            log::warn!("Failed to settle operator command nudge for turn {turn_id}: {error}");
            false
        }
    }
}

fn settle_missing_handoff(orch: &Orchestrator, job_id: &str, run_id: &str) -> bool {
    use crate::execution::handoff_followup::MissingHandoff;
    let short = &job_id[..job_id.len().min(8)];
    match crate::execution::handoff_followup::settle_missing_handoff(orch, job_id, run_id) {
        Ok(handoff @ (MissingHandoff::Asked | MissingHandoff::Continued)) => {
            if handoff == MissingHandoff::Asked {
                log::info!("Node {short} ended its turn without its handoff artifact; steered it");
            } else {
                log::info!(
                    "Node {short} ended another turn without its handoff artifact after committing \
                     or being cut; steered it again"
                );
            }
            let _ = orch.services.emitter.emit(
                "db-change",
                serde_json::json!({"table": "messages", "action": "insert"}),
            );
            orch.notifier.emit_change("attention_pushes");
        }
        Ok(MissingHandoff::Unhanded(node)) => {
            log::info!(
                "Node {short} ended without its handoff artifact after its steer; idle without \
                 handoff ({})",
                node.reason.as_str()
            );
            let _ = orch.services.emitter.emit(
                "db-change",
                serde_json::json!({"table": "jobs", "action": "update"}),
            );
            super::child_unhanded::tell_parent_unhanded(orch, job_id, &node);
        }
        Ok(MissingHandoff::NotOwed | MissingHandoff::AwaitingReply) => {}
        Err(error) => {
            log::warn!("Failed to settle node {short}'s missing handoff: {error}");
            return false;
        }
    }
    true
}

fn try_resume_delegated_parent(orch: &Orchestrator, run_id: &str) {
    let Some(job_id) = job_id_for_run(orch, run_id) else {
        return;
    };
    if let Err(e) =
        crate::execution::delegation::resume_suspended_parent_after_task_completion(orch, &job_id)
    {
        log::warn!(
            "Failed to resume suspended delegated parent after job {} finalized: {}",
            job_id,
            e
        );
    }
}

pub(super) fn run_fails_terminally(orch: &Orchestrator, run_id: &str) -> bool {
    blocking_text_lookup(
        orch,
        run_id,
        "SELECT jobs.id
         FROM runs
         JOIN jobs ON runs.job_id = jobs.id
         WHERE runs.id = ?1
           AND (jobs.parent_job_id IS NOT NULL OR jobs.agent_config_id = 'workflow')",
        TextColumn::Optional,
    )
    .is_some()
}

pub(super) fn run_is_one_shot(orch: &Orchestrator, run_id: &str) -> bool {
    let Some(job_id) = job_id_for_run(orch, run_id) else {
        return true;
    };
    crate::execution::delegation::is_call_child(orch, &job_id)
        || blocking_text_lookup(
            orch,
            &job_id,
            "SELECT id FROM jobs WHERE id = ?1 AND agent_config_id = 'workflow'",
            TextColumn::Optional,
        )
        .is_some()
}

pub fn fail_run(orch: &Orchestrator, run_id: &str, reason: &str) {
    fail_run_with_cause(orch, run_id, reason, None);
}

pub(crate) fn fail_run_with_cause(
    orch: &Orchestrator,
    run_id: &str,
    reason: &str,
    cause: Option<&str>,
) {
    if let Some(cause) = cause {
        record_run_cause_if_active(orch, run_id, cause);
    }
    if !run_fails_terminally(orch, run_id) {
        finalize_run(orch, run_id, RunStatus::Crashed);
        return;
    }

    let turn_id = orch
        .process_state
        .get_current_turn_id(run_id)
        .or_else(|| current_turn_id_for_run(orch, run_id));
    if let Some(turn_id) = turn_id {
        super::settle_calls_cut_off_by_process_end(orch, run_id, &turn_id, reason);
        if let Err(e) = apply_turn_outcome(orch, &turn_id, TurnState::Failed, None) {
            log::warn!(
                "fail_run: failed to mark turn {} as Failed for run {}: {}",
                turn_id,
                run_id,
                e
            );
        }
    }
    let _ = set_exit_reason(orch, run_id, reason);
    finalize_run(orch, run_id, RunStatus::Crashed);
}

pub fn record_run_failure_if_active(
    orch: &Orchestrator,
    run_id: &str,
    exit_reason: Option<&str>,
    error_message: &str,
) -> Result<bool, String> {
    let run_id = run_id.to_string();
    let exit_reason = exit_reason.map(str::to_string);
    let error_message = error_message.to_string();
    run_db_blocking({
        let dbs = orch.db.clone();
        move || async move {
            let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())?;
            db.write(|conn| {
                let run_id = run_id.clone();
                let exit_reason = exit_reason.clone();
                let error_message = error_message.clone();
                Box::pin(async move {
                    cairn_db::storage::record_run_failure_conn(
                        conn,
                        &run_id,
                        exit_reason.as_deref(),
                        &error_message,
                        true,
                    )
                    .await
                })
            })
            .await
            .map_err(|e| e.to_string())
        }
    })
}

pub(super) fn record_codex_retry_terminal(
    orch: &Orchestrator,
    run_id: &str,
    turn_id: &str,
    cause: CodexRetryTerminal,
) -> Result<bool, String> {
    let event = super::super::session::turn_error_event(
        run_id,
        None,
        Some(turn_id.to_string()),
        cause.explanation(),
    );
    run_db_blocking(|| async {
        let db = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
            .await
            .map_err(|error| error.to_string())?;
        db.write(|conn| {
            let event = event.clone();
            Box::pin(async move {
                let changed = conn
                    .execute(
                        "UPDATE runs SET exit_reason = ?2, error_message = ?3, updated_at = ?4
                     WHERE id = ?1 AND status IN ('starting', 'live') AND exit_reason IS NULL",
                        (
                            event.run_id.as_str(),
                            cause.exit_reason(),
                            cause.explanation(),
                            event.created_at,
                        ),
                    )
                    .await?;
                if changed == 1 {
                    crate::transcripts::stream_store::insert_event_conn(conn, &event).await?;
                    return Ok(true);
                }
                let mut existing = conn
                    .query(
                        "SELECT 1 FROM runs WHERE id = ?1 AND exit_reason = ?2
                       AND status IN ('starting', 'live')",
                        (event.run_id.as_str(), cause.exit_reason()),
                    )
                    .await?;
                Ok(existing.next().await?.is_some())
            })
        })
        .await
        .map_err(|error| error.to_string())
    })
}

pub fn record_run_cause_if_active(orch: &Orchestrator, run_id: &str, cause: &str) {
    let Some(cause) = cairn_core_base::security::sanitize::failure_cause(cause) else {
        return;
    };
    if let Err(error) = record_run_failure_if_active(orch, run_id, None, &cause) {
        log::warn!("Failed to record the failure cause of run {run_id}: {error}");
    }
}

pub fn interrupt_run_for_provider_depletion(
    orch: &Orchestrator,
    run_id: &str,
    tool_in_flight: bool,
) {
    let end_reason = if tool_in_flight {
        TurnEndReason::ProviderDepletedToolInFlight
    } else {
        TurnEndReason::ProviderDepleted
    };
    let turn_id = orch
        .process_state
        .get_current_turn_id(run_id)
        .or_else(|| current_turn_id_for_run(orch, run_id));
    if let Some(turn_id) = turn_id.as_deref() {
        if let Err(error) = interrupt_turn(orch, turn_id, Some(end_reason)) {
            log::warn!("Failed to interrupt depleted turn {turn_id} for run {run_id}: {error}");
        }
    }
    release_and_stop_process(orch, run_id);
    if let Some(turn_id) = turn_id.as_deref() {
        super::settle_calls_cut_off_by_process_end(
            orch,
            run_id,
            turn_id,
            &TurnEndReason::ProviderDepleted.to_string(),
        );
    }
    finalize_run(orch, run_id, RunStatus::Crashed);
}

pub fn finalize_run(orch: &Orchestrator, run_id: &str, status: RunStatus) {
    let _ = finalize_killed_run(orch, run_id, status, None);
}

pub(crate) fn finalize_killed_run(
    orch: &Orchestrator,
    run_id: &str,
    status: RunStatus,
    cut_off: Option<TurnEndReason>,
) -> Result<(), String> {
    finalize_run_inner(
        orch,
        run_id,
        status,
        FinalizeEffects::Ordinary,
        cut_off,
        None,
        None,
    )
    .inspect_err(|error| log::error!("Failed to finalize run {run_id}: {error}"))
}

pub(super) fn finalize_codex_retry_cut(orch: &Orchestrator, run_id: &str) -> Result<(), String> {
    finalize_run_inner(
        orch,
        run_id,
        RunStatus::Crashed,
        FinalizeEffects::Ordinary,
        Some(TurnEndReason::ProviderRetryTerminal),
        None,
        None,
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FinalizeEffects {
    Ordinary,
    OperatorCompact,
}

pub fn finalize_run_for_recovery(
    orch: &Orchestrator,
    run_id: &str,
    status: RunStatus,
) -> Result<(), String> {
    finalize_run_inner(
        orch,
        run_id,
        status,
        FinalizeEffects::Ordinary,
        Some(
            if run_exit_reason(orch, run_id).as_deref()
                == Some(crate::runs::outage::RUNNER_OUTAGE_RECOVERY)
            {
                TurnEndReason::RunnerOutageRecovery
            } else {
                TurnEndReason::WatchdogRecovery
            },
        ),
        None,
        None,
    )
}

pub fn finalize_run_for_operator_compact(
    orch: &Orchestrator,
    run_id: &str,
    status: RunStatus,
    locked_job_id: Option<&str>,
) -> Result<(), String> {
    finalize_run_inner(
        orch,
        run_id,
        status,
        FinalizeEffects::OperatorCompact,
        None,
        None,
        locked_job_id,
    )
}

struct TerminalCompletionClaim<'a> {
    turn_id: Option<String>,
    changes: Vec<serde_json::Value>,
    lost_call_changes: Vec<serde_json::Value>,
    publish: Box<dyn FnOnce() + 'a>,
}

#[allow(clippy::too_many_arguments)]
pub fn finalize_owned_completion(
    orch: &Orchestrator,
    identity: &ProcessIdentity,
    owner: Option<&ProcessTurnOwner>,
    status: RunStatus,
    reason: Option<&str>,
    cause: Option<&str>,
    publish: impl FnOnce(),
) -> bool {
    let run_id = identity.run_id();
    let job_id = job_id_for_run(orch, run_id);
    let lock = job_id.as_deref().map(|id| orch.job_launch_lock(id));
    let guard = lock
        .as_ref()
        .map(|lock| lock.lock().unwrap_or_else(|p| p.into_inner()));
    if host_shutdown_in_progress(orch, run_id)
        || orch.has_terminal_completion_claim(run_id)
        || !orch.process_state.is_process_identity_current(identity)
        || match owner {
            Some(owner) => {
                owner.process_identity() != identity
                    || !orch.process_state.is_turn_owner_current(owner)
            }
            None => orch.process_state.get_current_turn_id(run_id).is_some(),
        }
        || !matches!(
            run_status(orch, run_id).as_deref(),
            Some("starting" | "live")
        )
    {
        return false;
    }
    let retry_terminal = reason.and_then(CodexRetryTerminal::from_exit_reason);
    let result = (|| -> Result<_, String> {
        let mut changes = Vec::new();
        let mut process_loss_reason = None;
        let mut terminal_claim = None;
        if let Some(owner) = owner {
            let current = turn_state(orch, owner.turn_id())
                .ok_or_else(|| format!("Missing completing turn {}", owner.turn_id()))?
                .parse::<TurnState>()?;
            if !current.is_terminal() && status != RunStatus::Exited {
                terminal_claim = Some(
                    orch.claim_terminal_completion(run_id, owner.turn_id())
                        .ok_or_else(|| {
                            format!("Run {run_id} already has a terminal completion claim")
                        })?,
                );
                process_loss_reason = Some(reason.unwrap_or("crash").to_string());
            } else if !current.is_terminal() {
                changes.push(settle_turn_outcome(
                    orch,
                    owner.turn_id(),
                    TurnState::Complete,
                    None,
                    FailureOwner::Operator,
                )?);
            }
        }
        if let Some(retry_terminal) = retry_terminal {
            let turn_id = owner
                .ok_or_else(|| "Terminal retry has no turn owner".to_string())?
                .turn_id();
            if !record_codex_retry_terminal(orch, run_id, turn_id, retry_terminal)? {
                return Err(format!(
                    "Run {run_id} no longer accepts terminal retry settlement"
                ));
            }
        } else {
            if let Some(reason) = reason {
                set_exit_reason(orch, run_id, reason)?;
            }
            if status == RunStatus::Crashed {
                if let Some(cause) = cause {
                    record_run_cause_if_active(orch, run_id, cause);
                }
            }
        }
        if retry_terminal.is_none() || terminal_claim.is_none() {
            changes.push(settle_finalized_run(orch, run_id, status.clone())?);
        }
        if let Some(owner) = owner {
            if !orch.process_state.transition_to_warm_if_owned(owner) {
                log::warn!("Terminal run {run_id} no longer owns its accepted occupancy");
            }
        } else {
            orch.process_state.transition_to_warm_if_untracked(identity);
        }
        Ok((changes, process_loss_reason, terminal_claim))
    })();
    drop(guard);
    let (mut changes, process_loss_reason, mut terminal_claim) = match result {
        Ok(changes) => changes,
        Err(error) => {
            log::error!("Cannot claim terminal completion for run {run_id}: {error}");
            return false;
        }
    };
    let mut lost_call_changes = Vec::new();
    if let (Some(owner), Some(reason)) = (owner, process_loss_reason) {
        match super::unanswered_calls::settle_unanswered_calls_unpublished(
            orch,
            run_id,
            owner.turn_id(),
            super::unanswered_calls::InterruptCause::ProcessLost {
                exit_reason: reason,
            },
        ) {
            Ok(persisted) => lost_call_changes = persisted,
            Err(error) => {
                log::warn!("Cannot answer owned process-loss calls for {run_id}: {error}")
            }
        }
        let _guard = lock
            .as_ref()
            .map(|lock| lock.lock().unwrap_or_else(|p| p.into_inner()));
        let mut settle = || -> Result<(), String> {
            let current = turn_state(orch, owner.turn_id())
                .ok_or_else(|| format!("Missing completing turn {}", owner.turn_id()))?
                .parse::<TurnState>()?;
            if !current.is_terminal() {
                let change = if run_fails_terminally(orch, run_id) {
                    settle_turn_outcome(
                        orch,
                        owner.turn_id(),
                        TurnState::Failed,
                        retry_terminal.map(|_| TurnEndReason::ProviderRetryTerminal),
                        FailureOwner::Operator,
                    )?
                } else {
                    settle_turn_interruption(
                        orch,
                        owner.turn_id(),
                        Some(if retry_terminal.is_some() {
                            TurnEndReason::ProviderRetryTerminal
                        } else {
                            TurnEndReason::ProviderFailure
                        }),
                        FailureOwner::Operator,
                    )?
                };
                changes.push(change);
            }
            Ok(())
        };
        if let Err(error) = settle().or_else(|_| settle()) {
            log::error!("Cannot settle claimed terminal turn for {run_id}: {error}");
            if retry_terminal.is_some() {
                return false;
            }
        }
        if retry_terminal.is_some() {
            match settle_finalized_run(orch, run_id, status.clone()) {
                Ok(change) => changes.push(change),
                Err(error) => {
                    log::error!("Cannot close terminal retry run {run_id}: {error}");
                    return false;
                }
            }
        }
        drop(terminal_claim.take());
    }
    if retry_terminal.is_some() {
        release_and_stop_process(orch, run_id);
    }
    let claim = TerminalCompletionClaim {
        turn_id: owner.map(|owner| owner.turn_id().to_string()),
        changes,
        lost_call_changes,
        publish: Box::new(publish),
    };
    if let Err(error) = finalize_run_inner(
        orch,
        run_id,
        status,
        FinalizeEffects::Ordinary,
        None,
        Some(claim),
        None,
    ) {
        log::error!("Failed to finalize claimed completion for run {run_id}: {error}");
    }
    true
}

pub(crate) const HANDOFF_RELEASE_WAIT: std::time::Duration = std::time::Duration::from_secs(15);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EndedHandoff {
    NotOwned,
    ProviderStopped,
    ProviderUnconfirmed,
    WorkDeleted,
}

// WHY: Delivery takes the launch lock, so checking the owner and removing the process under one
// hold leaves no gap for a follow-up to begin on a run this is about to end. The turn stays
// running until the release is confirmed because every job status derivation reads it. The claim
// keeps other finalizers and the reaper off it, and the recorded exit reason lets a restart
// settle it as the handoff it was.
pub(crate) fn end_session_after_refused_handoff(
    orch: &Orchestrator,
    identity: &ProcessIdentity,
    owner: Option<&ProcessTurnOwner>,
    job_id: Option<&str>,
    settlement_delayed: impl Fn(&str),
) -> Result<EndedHandoff, String> {
    let run_id = identity.run_id();
    let launch_lock = job_id.map(|id| orch.job_launch_lock(id));
    let hold = || {
        launch_lock
            .as_ref()
            .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()))
    };
    let guard = hold();
    if orch.has_terminal_completion_claim(run_id)
        || !orch.process_state.owns_process_turn(identity, owner)
    {
        return Ok(EndedHandoff::NotOwned);
    }
    let turn_id = owner.map(ProcessTurnOwner::turn_id);
    let Some(claim) = orch.claim_terminal_completion(run_id, turn_id.unwrap_or_default()) else {
        return Ok(EndedHandoff::NotOwned);
    };
    let release = orch
        .process_state
        .pooled_attachment(run_id)
        .map(|thread| thread.watch_release());
    super::stop::teardown_process(
        orch,
        run_id,
        super::TerminalPolicy::Keep,
        super::CODEX_HANDOFF_UNCONFIRMED_EXIT_REASON,
    )?;
    let record = || set_exit_reason(orch, run_id, super::CODEX_HANDOFF_UNCONFIRMED_EXIT_REASON);
    if let Err(error) = record().or_else(|_| record()) {
        log::error!("Could not record why run {run_id} is ending: {error}");
    }
    drop(guard);
    orch.run_bearers
        .revoke_run(run_id, "its refused handoff ended the session");
    orch.codex_pool.release_run(run_id);
    let stopped = release.is_none_or(|release| release.confirmed_within(HANDOFF_RELEASE_WAIT));

    let settle = || {
        let _guard = hold();
        settle_refused_handoff(orch, run_id, turn_id)
    };
    let mut settled = settle().or_else(|_| settle());
    // WHY: Completion must not be announced over rows that still read live, and the process this
    // reader served is gone, so its thread is free to keep retrying the write.
    let mut retry_after = std::time::Duration::from_secs(1);
    let mut reported = false;
    let rows = loop {
        let error = match settled {
            Ok(rows) => break rows,
            Err(error) => error,
        };
        log::error!("Could not record the end of run {run_id} after its refused handoff: {error}");
        if !std::mem::replace(&mut reported, true) {
            settlement_delayed(&error);
        }
        std::thread::sleep(retry_after);
        retry_after = (retry_after * 2).min(std::time::Duration::from_secs(30));
        settled = settle();
    };
    drop(claim);
    let HandoffRows::Settled(changes) = rows else {
        log::warn!("Run {run_id} was deleted while its refused handoff was ending");
        return Ok(EndedHandoff::WorkDeleted);
    };
    finalize_run_inner(
        orch,
        run_id,
        RunStatus::Exited,
        FinalizeEffects::Ordinary,
        None,
        Some(TerminalCompletionClaim {
            turn_id: turn_id.map(str::to_string),
            changes,
            lost_call_changes: Vec::new(),
            publish: Box::new(|| {}),
        }),
        None,
    )?;
    Ok(if stopped {
        EndedHandoff::ProviderStopped
    } else {
        EndedHandoff::ProviderUnconfirmed
    })
}

enum HandoffRows {
    Settled(Vec<serde_json::Value>),
    Deleted,
}

// WHY: One transaction, because a completed turn over a live run already lets a sibling's
// recompute complete the job.
fn settle_refused_handoff(
    orch: &Orchestrator,
    run_id: &str,
    turn_id: Option<&str>,
) -> Result<HandoffRows, String> {
    let dbs = orch.db.clone();
    let run_id = run_id.to_string();
    let turn_id = turn_id.map(str::to_string);
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
            .await
            .map_err(|error| error.to_string())?;
        let settled = db
            .write(|conn| {
                let run_id = run_id.clone();
                let turn_id = turn_id.clone();
                Box::pin(async move {
                    settle_refused_handoff_conn(conn, &run_id, turn_id.as_deref()).await
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        let Some(settled_run) = settled else {
            return Ok(HandoffRows::Deleted);
        };
        let mut changes = Vec::new();
        if let Some(turn_id) = turn_id.as_deref() {
            changes.push(crate::notify::turn_db_change_for_id(&db, turn_id, "update").await);
        }
        if let Some(settled_run) = settled_run {
            changes.push(
                cairn_workflow::transitions::run::settled_run_change(
                    &db,
                    &run_id,
                    &RunStatus::Exited,
                    &settled_run,
                )
                .await,
            );
        }
        Ok(HandoffRows::Settled(changes))
    })
}

async fn settle_refused_handoff_conn(
    conn: &TrackedConnection,
    run_id: &str,
    turn_id: Option<&str>,
) -> DbResult<Option<Option<cairn_workflow::transitions::run::SettledRun>>> {
    let mut rows = conn
        .query(
            "SELECT (SELECT status FROM runs WHERE id = ?1),
                    (SELECT state FROM turns WHERE id = ?2)",
            cairn_db::turso::params![run_id, turn_id],
        )
        .await?;
    let (run_status, turn_state) = match rows.next().await? {
        Some(row) => (row.opt_text(0)?, row.opt_text(1)?),
        None => (None, None),
    };
    drop(rows);
    let Some(run_status) = run_status else {
        return Ok(None);
    };
    if let Some(turn_id) = turn_id {
        let Some(turn_state) = turn_state else {
            return Ok(None);
        };
        let turn_state: TurnState = turn_state.parse().map_err(DbError::internal)?;
        if !turn_state.is_terminal() {
            settle_turn_outcome_conn(
                conn,
                turn_id,
                TurnState::Complete,
                Some(TurnEndReason::ArtifactHandoff),
                FailureOwner::Operator,
            )
            .await?;
        }
    }
    if matches!(run_status.as_str(), "exited" | "crashed") {
        return Ok(Some(None));
    }
    set_exit_reason_conn(conn, run_id, super::CODEX_HANDOFF_UNCONFIRMED_EXIT_REASON).await?;
    cairn_workflow::transitions::run::settle_run_conn(conn, run_id, &RunStatus::Exited)
        .await?
        .map(|settled| Some(Some(settled)))
        .map_err(|refused| DbError::internal(refused.to_string()))
}

fn process_end_cut_off(
    orch: &Orchestrator,
    run_id: &str,
    turn_id: &str,
    status: &RunStatus,
    effects: FinalizeEffects,
    cut_off: Option<&TurnEndReason>,
) -> Option<String> {
    if effects == FinalizeEffects::OperatorCompact || host_shutdown_in_progress(orch, run_id) {
        return None;
    }
    let cut = match turn_state(orch, turn_id)?.as_str() {
        "running" => cut_off.is_some() || *status == RunStatus::Crashed,
        "interrupted" => {
            cut_off.is_some()
                && turn_end_reason(orch, turn_id).is_some_and(|reason| {
                    reason == TurnEndReason::UserStop.to_string()
                        || reason == TurnEndReason::WatchdogRecovery.to_string()
                        || reason == TurnEndReason::RunnerOutageRecovery.to_string()
                })
        }
        _ => false,
    };
    cut.then(|| run_exit_reason(orch, run_id).unwrap_or_else(|| "crash".to_string()))
}

fn settle_finalized_run(
    orch: &Orchestrator,
    run_id: &str,
    status: RunStatus,
) -> Result<serde_json::Value, String> {
    run_db_blocking({
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        move || async move {
            let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())?;
            cairn_workflow::transitions::run::settle_run(&db, &run_id, status)
                .await
                .map(|(_, change)| change)
                .map_err(|e| e.to_string())
        }
    })
}

fn finalize_run_inner(
    orch: &Orchestrator,
    run_id: &str,
    status: RunStatus,
    effects: FinalizeEffects,
    cut_off: Option<TurnEndReason>,
    claim: Option<TerminalCompletionClaim<'_>>,
    locked_job_id: Option<&str>,
) -> Result<(), String> {
    orch.resolution_responses.lock().unwrap().remove(run_id);
    let claimed = claim.is_some();
    let mut first_error = None;
    orch.run_bearers
        .revoke_run(run_id, &format!("finalized ({status})"));
    orch.codex_pool.release_run(run_id);
    release_process_admission(orch, run_id);
    if let Some(job_id) = job_id_for_run(orch, run_id) {
        crate::orchestrator::session::cleanup_prompt_file(
            &crate::scratch::job_scratch_dir(&job_id),
            run_id,
        );
    }

    let job_id = job_id_for_run(orch, run_id);
    let launch_lock = job_id
        .as_deref()
        .filter(|id| Some(*id) != locked_job_id && !claimed)
        .map(|id| orch.job_launch_lock(id));
    let mut guard = launch_lock
        .as_ref()
        .map(|lock| lock.lock().unwrap_or_else(|p| p.into_inner()));
    if !claimed && orch.has_terminal_completion_claim(run_id) {
        return Ok(());
    }
    let exit_reason = run_exit_reason(orch, run_id);
    let retry_terminal = exit_reason
        .as_deref()
        .and_then(CodexRetryTerminal::from_exit_reason);
    let session_waits =
        exit_reason.as_deref() == Some(super::CODEX_POOLED_RESUME_DEFERRED_EXIT_REASON);
    let status = if retry_terminal.is_some() {
        RunStatus::Crashed
    } else {
        status
    };
    let mut generic_claim = None;
    let mut generic_changes = Vec::new();

    let turn_id = if let Some(claim) = claim {
        crate::execution::jobs::on_call_run_finalized(orch, run_id);
        // WHY: The first notification can synchronously attach a successor.
        for change in claim.lost_call_changes.into_iter().chain(claim.changes) {
            let _ = orch.services.emitter.emit("db-change", change);
        }
        (claim.publish)();
        claim.turn_id
    } else {
        orch.process_state
            .get_current_turn_id(run_id)
            .or_else(|| current_turn_id_for_run(orch, run_id))
    };
    if !claimed {
        if let Some(turn_id) = turn_id.as_deref() {
            generic_claim = Some(
                orch.claim_terminal_completion(run_id, turn_id)
                    .ok_or_else(|| {
                        format!("Run {run_id} already has a terminal completion claim")
                    })?,
            );
        }
    }
    let provider_held = if let Some(turn_id) = turn_id.as_deref() {
        run_db_blocking({
            let dbs = orch.db.clone();
            let turn_id = turn_id.to_string();
            move || async move {
                let db = cairn_core_base::routing::owning_db_for_turn(&dbs, &turn_id)
                    .await
                    .map_err(|error| error.to_string())?;
                db.query_opt_text(
                    "SELECT id FROM turns WHERE id = ?1 AND state = 'yielded' AND yield_reason = 'provider_limit'",
                    (turn_id,),
                ).await.map(|id| id.is_some()).map_err(|error| error.to_string())
            }
        })?
    } else {
        false
    };
    if provider_held || session_waits {
        if !matches!(
            run_status(orch, run_id).as_deref(),
            Some("exited" | "crashed")
        ) {
            generic_changes.push(settle_finalized_run(orch, run_id, status)?);
        }
        drop(generic_claim.take());
        drop(guard.take());
        for change in generic_changes {
            let _ = orch.services.emitter.emit("db-change", change);
        }
        if !claimed {
            crate::execution::jobs::on_call_run_finalized(orch, run_id);
        }
        return Ok(());
    }
    drop(guard.take());
    if let Some(turn_id) = turn_id.as_deref() {
        if let Some(exit_reason) =
            process_end_cut_off(orch, run_id, turn_id, &status, effects, cut_off.as_ref())
        {
            match super::unanswered_calls::settle_unanswered_calls_unpublished(
                orch,
                run_id,
                turn_id,
                super::unanswered_calls::InterruptCause::ProcessLost { exit_reason },
            ) {
                Ok(changes) => generic_changes.extend(changes),
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
    }
    guard = launch_lock
        .as_ref()
        .map(|lock| lock.lock().unwrap_or_else(|p| p.into_inner()));
    let had_active_turn = turn_id.is_some();
    if let Some(ref turn_id) = turn_id.as_ref().filter(|_| !claimed) {
        if let Some(turn_state) = turn_state(orch, turn_id) {
            let result = if matches!(
                turn_state.as_str(),
                "complete" | "failed" | "cancelled" | "interrupted" | "yielded"
            ) || effects == FinalizeEffects::OperatorCompact
            {
                Ok(None)
            } else if retry_terminal.is_some() {
                if run_fails_terminally(orch, run_id) || turn_state == "pending" {
                    settle_turn_outcome(
                        orch,
                        turn_id,
                        TurnState::Failed,
                        Some(TurnEndReason::ProviderRetryTerminal),
                        FailureOwner::Operator,
                    )
                    .map(Some)
                } else {
                    settle_turn_interruption(
                        orch,
                        turn_id,
                        Some(TurnEndReason::ProviderRetryTerminal),
                        FailureOwner::Operator,
                    )
                    .map(Some)
                }
            } else if let (Some(reason), "running") = (cut_off.as_ref(), turn_state.as_str()) {
                settle_turn_interruption(
                    orch,
                    turn_id,
                    Some(reason.clone()),
                    FailureOwner::Operator,
                )
                .map(Some)
            } else if status == RunStatus::Exited {
                let outcome = if turn_state.as_str() == "pending" {
                    TurnState::Failed
                } else {
                    TurnState::Complete
                };
                settle_turn_outcome(orch, turn_id, outcome, None, FailureOwner::Operator).map(Some)
            } else if turn_state.as_str() == "running" {
                settle_turn_interruption(
                    orch,
                    turn_id,
                    Some(TurnEndReason::Crash),
                    FailureOwner::Operator,
                )
                .map(Some)
            } else {
                settle_turn_outcome(
                    orch,
                    turn_id,
                    TurnState::Failed,
                    None,
                    FailureOwner::Operator,
                )
                .map(Some)
            };
            let result = result.map(|change| generic_changes.extend(change));
            if let Err(e) = result {
                log::warn!(
                    "Failed to finalize turn {} for run {}: {}",
                    turn_id,
                    run_id,
                    e
                );
                first_error.get_or_insert(e);
            }
        }
    }

    let current_status = run_status(orch, run_id);
    if !claimed && matches!(current_status.as_deref(), Some("exited") | Some("crashed")) {
        log::info!(
            "Run {} already finalized as {:?}, skipping re-finalization as {:?}",
            &run_id[..run_id.len().min(8)],
            current_status,
            status
        );
        drop(generic_claim.take());
        drop(guard.take());
        for change in generic_changes {
            let _ = orch.services.emitter.emit("db-change", change);
        }
        crate::execution::jobs::on_call_run_finalized(orch, run_id);
        crate::execution::jobs::replacement::retire_held_for_terminal_run(orch, run_id);
        maybe_journal_call_result(orch, run_id, job_id_for_run(orch, run_id).as_deref());
        let _ = orch
            .services
            .emitter
            .emit("run-completed", serde_json::json!(run_id));
        let _ = orch.run_completions.send(run_id.to_string());
        try_resume_delegated_parent(orch, run_id);
        if retry_terminal.is_none() {
            if let Err(error) =
                crate::messages::delivery::flush_pending_directs_on_idle(orch, run_id)
            {
                log::warn!("already-finalized queued delivery flush failed: {error}");
            }
        }
        return first_error.map_or(Ok(()), Err);
    }

    if !claimed {
        match settle_finalized_run(orch, run_id, status.clone()) {
            Ok(change) => generic_changes.push(change),
            Err(error) => {
                log::error!("Failed to transition run {run_id}: {error}");
                first_error.get_or_insert(error);
            }
        }
    }
    drop(generic_claim.take());
    drop(guard.take());
    for change in generic_changes {
        let _ = orch.services.emitter.emit("db-change", change);
    }
    if !claimed && retry_terminal.is_some() {
        super::super::session::publish_turn_error_event(orch, run_id, None);
    }
    crate::execution::jobs::replacement::retire_held_for_terminal_run(orch, run_id);

    if let Some(fence_reason) = superseded_run_reason(orch, run_id) {
        log::warn!(
            "canonical_fence: finalizing superseded run {} without its ordinary turn-end effects",
            &run_id[..run_id.len().min(8)]
        );
        let _ = set_exit_reason(orch, run_id, EXIT_REASON_SUPERSEDED);
        log::debug!("canonical_fence: {fence_reason}");
        if !claimed {
            crate::execution::jobs::on_call_run_finalized(orch, run_id);
        }
        let _ = orch
            .services
            .emitter
            .emit("run-completed", serde_json::json!(run_id));
        let _ = orch.run_completions.send(run_id.to_string());
        return first_error.map_or(Ok(()), Err);
    }

    if !claimed {
        crate::execution::jobs::on_call_run_finalized(orch, run_id);
    }

    if effects == FinalizeEffects::OperatorCompact {
        let _ = orch
            .services
            .emitter
            .emit("run-completed", serde_json::json!(run_id));
        let _ = orch.run_completions.send(run_id.to_string());
        return first_error.map_or(Ok(()), Err);
    }

    let job_id = job_id_for_run(orch, run_id);

    maybe_journal_call_result(orch, run_id, job_id.as_deref());

    if had_active_turn {
        if let Some(job_id) = job_id.clone() {
            spawn_turn_end_checks(orch, &job_id, turn_id.as_deref());
            spawn_checks_settled_edge(orch, &job_id);
            let recompute_started = std::time::Instant::now();
            if let Err(e) = crate::execution::advancement::recompute_job(orch, &job_id) {
                log::error!(
                    "Failed to recompute job {} after run finalize: {}",
                    job_id,
                    e
                );
            }
            super::turn_end_tail::emit_step(
                "turn_end_tail_step",
                run_id,
                Some(&job_id),
                turn_id.as_deref(),
                "finalize_recompute",
                recompute_started.elapsed().as_micros(),
            );
            reduce_nodeless_delegated_child(orch, &job_id);
            settle_missing_return(orch, &job_id, run_id);
            emit_for_turn_end(orch, &job_id);
            if retry_terminal.is_none() {
                if let Err(error) =
                    crate::messages::delivery::flush_pending_directs_on_idle(orch, run_id)
                {
                    log::warn!("run-terminal queued delivery flush failed: {error}");
                }
            }
        }
    } else if let Some(ref job_id) = job_id {
        reduce_nodeless_delegated_child(orch, job_id);
        log::info!(
            "Run {} exited without an active turn; reduced node-less child {} from run + artifact",
            &run_id[..run_id.len().min(8)],
            &job_id[..job_id.len().min(8)]
        );
    }

    if let Some(job_id) = job_id.as_deref() {
        orch.pr().merge_inputs_changed(orch, job_id);
    }
    try_resume_delegated_parent(orch, run_id);

    let _ = orch
        .services
        .emitter
        .emit("run-completed", serde_json::json!(run_id));

    let _ = orch.run_completions.send(run_id.to_string());

    let reseed_fallback = if status == RunStatus::Crashed && retry_terminal.is_none() {
        handle_session_crash(orch, run_id)
    } else {
        None
    };

    if let Some(plan) = reseed_fallback {
        spawn_digest_reseed_fallback(orch, plan);
    }
    first_error.map_or(Ok(()), Err)
}

const EXIT_REASON_SUPERSEDED: &str = "superseded";

fn superseded_run_reason(orch: &Orchestrator, run_id: &str) -> Option<String> {
    let dbs = orch.db.clone();
    let run = run_id.to_string();
    let fence = run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run)
            .await
            .map_err(|error| error.to_string())?;
        crate::execution::canonical::fence_for_run(&db, &run)
            .await
            .map_err(|error| error.to_string())
    });
    match fence {
        Ok(fence) => fence.refusal(),
        Err(error) => Some(format!(
            "could not read canonical lineage for run {run_id}: {error}"
        )),
    }
}

pub struct DigestReseedFallback {
    pub job_id: String,
    pub session_id: String,
}

fn should_fall_back_to_digest_reseed(
    status: &RunStatus,
    start_mode: Option<&str>,
    exit_reason: Option<&str>,
) -> bool {
    *status == RunStatus::Crashed
        && matches!(start_mode, Some("resume" | "fork"))
        && exit_reason.and_then(crate::backends::BackendFailure::from_exit_reason)
            == Some(crate::backends::BackendFailure::SessionUnresolvable)
}

fn claim_reseed_fallback(
    attempted: &std::sync::Mutex<std::collections::HashSet<String>>,
    session_id: &str,
) -> bool {
    let mut attempted = attempted.lock().unwrap();
    attempted.insert(session_id.to_string())
}

pub const LAUNCH_ATTACH_FAILED_EXIT_REASON: &str = "launch_attach_failed";

pub fn handle_session_crash(orch: &Orchestrator, run_id: &str) -> Option<DigestReseedFallback> {
    let dbs = orch.db.clone();
    let log_run_id = run_id.to_string();
    let query_run_id = run_id.to_string();
    let run_info = run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_run(&dbs, &query_run_id)
            .await
            .map_err(|e| e.to_string())?;
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT session_id, start_mode, exit_reason, job_id
                         FROM runs
                         WHERE id = ?1",
                        (query_run_id.as_str(),),
                    )
                    .await?;
                rows.next()
                    .await?
                    .map(|row| {
                        Ok((
                            row.opt_text(0)?,
                            row.opt_text(1)?,
                            row.opt_text(2)?,
                            row.opt_text(3)?,
                        ))
                    })
                    .transpose()
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
    .ok()
    .flatten();

    let (Some(session_id), start_mode, exit_reason, job_id) = run_info? else {
        return None;
    };

    if !should_fall_back_to_digest_reseed(
        &RunStatus::Crashed,
        start_mode.as_deref(),
        exit_reason.as_deref(),
    ) {
        if exit_reason.as_deref() == Some(LAUNCH_ATTACH_FAILED_EXIT_REASON) {
            log::info!(
                "Resume run {} for session {} was refused before a process attached; \
                 the session was not used",
                &log_run_id[..log_run_id.len().min(8)],
                &session_id[..session_id.len().min(8)]
            );
            return None;
        }
        if start_mode.as_deref() == Some("resume") {
            log::warn!(
                "Resume run {} crashed for session {} — \
                 session may be invalid. If this repeats, session rotation may be needed.",
                &log_run_id[..log_run_id.len().min(8)],
                &session_id[..session_id.len().min(8)]
            );
        }
        return None;
    }

    let Some(job_id) = job_id else {
        log::warn!(
            "Run {} reported an unresolvable session but has no job to reseed",
            &log_run_id[..log_run_id.len().min(8)]
        );
        return None;
    };

    if !claim_reseed_fallback(&orch.session_reseed_fallback_attempted, &session_id) {
        log::warn!(
            "Session {} already had a digest-reseed fallback attempt; not retrying for run {}",
            &session_id[..session_id.len().min(8)],
            &log_run_id[..log_run_id.len().min(8)]
        );
        return None;
    }

    log::warn!(
        "Run {} ({}) crashed because the conversation session {} replays was unresolvable \
         by the backend — reseeding the job from its transcript digest.",
        &log_run_id[..log_run_id.len().min(8)],
        start_mode.as_deref().unwrap_or("unknown start"),
        &session_id[..session_id.len().min(8)]
    );

    Some(DigestReseedFallback { job_id, session_id })
}

fn spawn_digest_reseed_fallback(orch: &Orchestrator, plan: DigestReseedFallback) {
    let orch = orch.clone();
    let spawn_job_id = plan.job_id.clone();
    if let Err(error) = std::thread::Builder::new()
        .name("session-reseed-fallback".to_string())
        .spawn(move || run_digest_reseed_fallback(&orch, &plan))
    {
        log::warn!(
            "Failed to schedule the digest-reseed fallback for job {}: {}",
            spawn_job_id,
            error
        );
    }
}

pub fn run_digest_reseed_fallback(orch: &Orchestrator, plan: &DigestReseedFallback) {
    if let Err(error) =
        crate::execution::jobs::recover_unresolvable_session_from_digest(orch, &plan.job_id)
    {
        log::warn!(
            "Digest-reseed fallback for job {} (session {}) did not launch: {}",
            plan.job_id,
            &plan.session_id[..plan.session_id.len().min(8)],
            error
        );
    }
}

#[cfg(test)]
mod session_reseed_fallback_tests {
    use super::{claim_reseed_fallback, should_fall_back_to_digest_reseed};
    use crate::models::RunStatus;
    use std::collections::HashSet;
    use std::sync::Mutex;

    #[test]
    fn a_fresh_start_never_falls_back() {
        assert!(!should_fall_back_to_digest_reseed(
            &RunStatus::Crashed,
            Some("fresh"),
            Some("session_unresolvable")
        ));
        assert!(!should_fall_back_to_digest_reseed(
            &RunStatus::Crashed,
            None,
            Some("session_unresolvable")
        ));
    }

    #[test]
    fn a_resume_or_fork_whose_conversation_is_gone_falls_back() {
        for mode in ["resume", "fork"] {
            assert!(
                should_fall_back_to_digest_reseed(
                    &RunStatus::Crashed,
                    Some(mode),
                    Some("session_unresolvable")
                ),
                "{mode}"
            );
        }
    }

    #[test]
    fn a_clean_exit_never_falls_back() {
        assert!(!should_fall_back_to_digest_reseed(
            &RunStatus::Exited,
            Some("resume"),
            Some("session_unresolvable")
        ));
    }

    #[test]
    fn other_crash_reasons_never_fall_back() {
        for reason in [
            None,
            Some("capacity_retry"),
            Some("turn_failed"),
            Some("crash"),
            Some("session_start_rejected"),
            Some("session_id_in_use"),
        ] {
            assert!(
                !should_fall_back_to_digest_reseed(&RunStatus::Crashed, Some("resume"), reason),
                "exit reason {reason:?} must not trigger the fallback"
            );
        }
    }

    #[test]
    fn a_session_is_claimed_exactly_once() {
        let attempted = Mutex::new(HashSet::new());
        assert!(claim_reseed_fallback(&attempted, "session-a"));
        assert!(!claim_reseed_fallback(&attempted, "session-a"));
        assert!(claim_reseed_fallback(&attempted, "session-b"));
    }
}

#[cfg(test)]
mod ordering_tests {
    const SOURCE: &str = include_str!("finalize.rs");

    fn function_source(func_signature: &str) -> &str {
        let start = SOURCE
            .find(func_signature)
            .unwrap_or_else(|| panic!("caller {func_signature} present in source"));
        SOURCE[start..]
            .split_once("\n}")
            .expect("top-level function has a closing brace")
            .0
    }

    fn assert_settled_edge_after_spawn(func_signature: &str) {
        let body = function_source(func_signature);
        let spawn = body
            .find("spawn_turn_end_checks(orch")
            .expect("spawn_turn_end_checks call present");
        let settled = body
            .find("spawn_checks_settled_edge(orch")
            .expect("spawn_checks_settled_edge call present");
        assert!(
            spawn < settled,
            "{func_signature}: spawn_checks_settled_edge must follow spawn_turn_end_checks (cairn-3437)"
        );
    }

    #[test]
    fn the_tail_wakes_parents_after_its_recompute() {
        let body = function_source("fn run_turn_end_tail(");
        let at = |step: &str| {
            body.find(&format!("\"{step}\""))
                .unwrap_or_else(|| panic!("{step} step present"))
        };
        assert!(at("recompute") < at("parent_resume"));
        assert!(at("parent_resume") < at("completion_broadcast"));
    }

    #[test]
    fn turn_end_callers_evaluate_settlement_after_arming_the_wave() {
        assert_settled_edge_after_spawn("fn run_turn_end_tail(");
        assert_settled_edge_after_spawn("fn finalize_run_inner(");
    }

    #[test]
    fn reseed_fallback_is_spawned_after_recompute() {
        let body = function_source("fn finalize_run_inner(");
        let recompute = body
            .find("recompute_job(orch")
            .expect("recompute_job call present");
        let fallback = body
            .find("spawn_digest_reseed_fallback(orch")
            .expect("spawn_digest_reseed_fallback call present");
        assert!(
            recompute < fallback,
            "finalize_run: the reseed fallback must be spawned after recompute_job (cairn-3104)"
        );
    }
}
