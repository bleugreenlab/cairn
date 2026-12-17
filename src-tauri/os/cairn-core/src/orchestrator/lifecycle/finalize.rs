//! Warm transition, run finalization, and task-failure finalize. Sliced
//! verbatim from the former `lifecycle.rs`.

use crate::agent_process::process::{JobPauseState, ProcessIdentity, ProcessTurnOwner};
use crate::execution::jobs::GoalReconciliation;
use crate::models::{CodexRetryTerminal, RunStatus, TurnEndReason, TurnState};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{run_db_blocking, RowExt};

use super::common::*;
use super::review_push::{emit_for_turn_end, spawn_checks_settled_edge, spawn_turn_end_checks};
use super::turn_end_tail::{TailClock, TailOrder, TailReport};

/// Warm a run whose current turn is durably yielded to a provider-owned hold.
/// The hold's owner writes the yield and the hold together; this only parks the
/// process and refreshes the projection. The work is unfinished, so it must not
/// publish a turn-end verdict or check wave. The yielded turn remains the job
/// head until the hold resolves it.
///
/// This run-scoped boundary serves Claude's host-owned provider hold. Provider
/// terminal callbacks must instead carry their captured process and turn owner.
pub fn warm_provider_held_run(orch: &Orchestrator, run_id: &str) -> bool {
    let warmed = orch.process_state.transition_to_warm(run_id);
    if let Some(job_id) = job_id_for_run(orch, run_id) {
        if let Err(error) = crate::execution::advancement::recompute_job(orch, &job_id) {
            log::error!("Failed to recompute yielded job {job_id}: {error}");
        }
    }
    warmed
}

/// Transition a run to warm state after successful turn completion.
///
/// The Run stays `Live` in the DB — no durable status change.
/// Completes the current Turn and transitions process occupancy to Idle.
///
/// Returns true if the process was successfully transitioned to warm.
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

/// Settle and release only the turn accepted by the reader, then hand the
/// turn-end tail to the job's lane (`turn_end_tail`) and return. The lock order
/// is job launch authority, then short process-registry snapshots or database
/// work, never the registry mutex across database work. The tail runs after
/// launch authority is released, off the reader: it can launch successors.
pub fn transition_owned_completion_to_warm(
    orch: &Orchestrator,
    identity: &ProcessIdentity,
    owner: Option<&ProcessTurnOwner>,
    outcome: Option<(TurnState, Option<TurnEndReason>)>,
) -> bool {
    let entered = std::time::Instant::now();
    // A turn ending cleanly may leave calls of its own open: their replies
    // would reach nobody. They are set aside and answered while the turn is
    // still the job's running head, so no successor can be admitted before
    // its prompt can carry those answers. A turn a durable park already
    // yielded is no longer running and is resumed by its own waits.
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
    // Stamped as the settle returns: what the reader still does from here,
    // until it is back on its stream, is the cost the lane exists to bound.
    let order = TailOrder::settled_now(run_id, job_id.clone(), turn_id);
    let settled_at = order.settled_at;
    #[cfg(test)]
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
    // `step_us` is settle to return; `duration_us` is the whole transition,
    // the settle's own database work included.
    let mut released = crate::resume_timing::ResumeTimingEvent::new("turn_end_reader_released");
    released.run_id = Some(run_id);
    released.job_id = job_id.as_deref();
    released.turn_id = turn_id;
    released.reason = Some("reader");
    released.step_us = Some(after_settle.as_micros());
    released.duration_us = Some(entered.elapsed().as_micros());
    released.emit();
    #[cfg(test)]
    orch.turn_end_tails.record_reader_release(after_settle);
    true
}

/// Whether a release owes the turn a turn-end tail, and so writes its owed
/// marker before settling it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OweTail {
    Yes,
    No,
}

/// `failure_owner` says who answers a failed `outcome`: the operator, unless
/// the caller claims an automatic retry next.
pub fn release_owned_completion(
    orch: &Orchestrator,
    identity: &ProcessIdentity,
    owner: Option<&ProcessTurnOwner>,
    outcome: Option<(TurnState, Option<TurnEndReason>)>,
    failure_owner: FailureOwner,
) -> bool {
    release_completion(orch, identity, owner, outcome, failure_owner, OweTail::No).is_some()
}

/// [`release_owned_completion`], answering the run's job when it released.
/// With [`OweTail::Yes`], the turn's owed tail marker is written under launch
/// authority before the settle; see [`release_completion_locked`].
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

/// The owed marker is written only once this release has proved it owns the
/// turn, and is rolled back only by the release that inserted it, before it
/// gives up launch authority. A marker already standing belongs to an earlier
/// release of the same turn whose tail is queued, so a later, rejected
/// callback never touches it. A marker that cannot be written fails the
/// release like a settle that cannot be written: nothing durable would owe the
/// tail.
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
    // Before the settle, so no crash leaves a settled turn whose tail nothing
    // owes.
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
        // A durable park, operator stop or terminal tool may already have settled
        // this exact turn. Preserve that disposition; a failed lookup or write is
        // not permission to clear occupancy and advertise successful completion.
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
    // Before anything that follows the release: the warm tail can stall on
    // provider control long enough for a watchdog to expire a lease on a turn
    // that is already over.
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

/// Tell the run's provider watchdog that Cairn has settled `turn_id` while its
/// process lives on, so a lease armed for that turn is disarmed now rather than
/// when (or if) the provider's own stream ends it.
pub(super) fn tell_turn_settled(orch: &Orchestrator, run_id: &str, turn_id: &str) {
    orch.process_state
        .turn_settles
        .settle(run_id, turn_id, "turn_settled");
}

/// Whether `turn_id` is still its job's head turn, so the tail of that turn
/// still speaks for the job. A tail with no turn, or whose job's head cannot
/// be read, keeps going: skipping a follow-up loses it, running a stale one
/// costs at most an idempotent repeat.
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

/// Whether the job's stored status is one no recompute moves it off.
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

/// Whether the tail may run its run-facing `step`: no newer turn on the job
/// has taken over. Asked before each such step, since an earlier one (the idle
/// flush) can itself admit the successor.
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

/// Everything a warm turn end owes once its turn is settled, as named, timed
/// steps in a fixed order. It runs on the job's turn-end lane
/// (`turn_end_tail::TurnEndTails`), never on the provider reader, one tail at
/// a time per job.
///
/// Job status is a derived projection, so the tail opens by recomputing it now
/// that the turn is terminal: that derives Blocked (an open `user` confirm
/// gate), Complete, and the DAG advance. Terminal-tool completion (a child's
/// `return`, CAIRN-1576) also ends here rather than in `finalize_run`, so the
/// whole completion contract lives here too: the parent wake and the completion
/// broadcast follow the recompute, so both observe the child's derived status.
///
/// The run-facing steps (the owed-output follow-ups, the goal reconcile, the
/// idle flush, the call-child reap) speak for the turn that ended, so each runs
/// only while that turn is still the job's head. A successor admitted while the
/// tail waited owns the job; the job-level steps run regardless, being
/// idempotent or self-gating. The check before a step is an early exit; each
/// effect is fenced where it happens. The owed-output follow-ups decide from
/// the job's latest work turn inside their own write, so a successor makes them
/// owe nothing. The goal reconcile runs under the launch lock its check shares.
/// The idle flush hands its launch the turn it expects at the head, checked
/// under the launch lock. The reap rereads the head's state itself.
///
/// A step that fails for a reason a retry can mend (a recompute or follow-up
/// the database refused, a flush that could not dispatch) stops the tail
/// there: every later step may depend on it, the parent wake and the inline
/// waiters' broadcast on the recompute above all. The owed marker stays, and a
/// retry resumes at that step, never repeating one already done
/// ([`TailOrder::done`]).
pub(super) fn run_turn_end_tail(orch: &Orchestrator, order: &TailOrder) -> TailReport {
    let mut tail = TailClock::start(order);
    let run_id = order.run_id.as_str();
    let turn_id = order.turn_id.as_deref();
    if let Some(job_id) = order.job_id.as_deref() {
        tail.step(orch, "turn_end_checks", || {
            // Turn-end project checks (when:review), detached so the suite
            // never blocks the turn from ending. Detached review-cadence
            // checks are child feedback and do not gate the parent review
            // wake; semantic liveness remains owned by `issue_settled` in the
            // recompute hook.
            spawn_turn_end_checks(orch, job_id, turn_id);
            // Immediately after, so a turn end that arms NO wave still
            // settles this node's watchers instead of leaving them asleep on
            // lanes nothing will ever run (CAIRN-3437).
            spawn_checks_settled_edge(orch, job_id);
        });
        let recomputed = tail.step(orch, "recompute", || {
            crate::execution::advancement::recompute_job(orch, job_id)
        });
        if let Some(Err(error)) = recomputed {
            log::error!("Failed to recompute job {job_id} after warm transition: {error}");
            // The parent wake and the inline waiters act on the stored status.
            // When that is already terminal, announcing it reports nothing the
            // row does not already say, so they may run while the recompute is
            // retried. Any other stored status may be one this recompute would
            // have changed, and nothing that announces it may run.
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
            // An abandonment commits before its own recompute and reduction,
            // and a retry of the settlement reads it as owing nothing. The
            // retry rederives from that durable abandonment instead.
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
            // The head check and the goal request share launch authority, so a
            // warm delivery (which lifts a paused goal under the same lock)
            // cannot slip between them. The reconcile takes no launch lock of
            // its own: it reads the job and talks to the provider's control.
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
        // The agent went idle: a fact-driven event tells any in-flight
        // `watch` the issue is actionable (or resolved).
        tail.step(orch, "turn_end_emit", || emit_for_turn_end(orch, job_id));
        // Flush directs and side-channel notices queued mid-turn for this
        // run. If this turn was the run's last, no further prompt boundary
        // fires, so without this they would sit unclaimed (CAIRN-1297).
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
    // A child that completes through this warm path keeps its process, so it
    // never reaches stdout EOF and `finalize_run` never runs for it: without
    // this wake a suspended batch parent hangs. Self-gating, so a cheap no-op
    // for every job that is not a delegated child.
    tail.step(orch, "parent_resume", || {
        try_resume_delegated_parent(orch, run_id)
    });
    // The internal broadcast `spawn_task_packets`' inline wait reads, so a
    // child that finishes fast returns inline. Not the frontend
    // `run-completed`: the run is warm, so the frontend hears
    // `run-turn-completed` from the reader.
    tail.step(orch, "completion_broadcast", || {
        let _ = orch.run_completions.send(run_id.to_string());
    });
    // A one-shot ephemeral call child is never resumed; once its work is
    // done, reap it instead of leaving it in the warm pool (CAIRN-2543).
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

/// End a retained physical process lifetime without losing its admission claim.
///
/// The handle is the only in-memory carrier for its generation-fenced provider
/// claim, so release must always precede removal.
pub fn release_and_stop_process(orch: &Orchestrator, run_id: &str) -> bool {
    if orch
        .resolution_responses
        .lock()
        .unwrap()
        .contains_key(run_id)
    {
        return false;
    }
    // Do not remove the handle carrying the only retryable copy of a claim
    // until its terminal obligation is durably recorded. A later teardown
    // callback can retry after a transient database/journal failure.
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
    // The fenced write either released this generation or proved that it no
    // longer owns the row. Only now may teardown consume the in-memory carrier.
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

/// Whether watchdog recovery cut `turn_id`. Recovery owns that job's
/// continuation: its successor turn.
fn watchdog_cut(orch: &Orchestrator, turn_id: &str) -> bool {
    blocking_text_lookup(
        orch,
        turn_id,
        "SELECT id FROM turns WHERE id = ?1 AND end_reason = 'watchdog_recovery'",
        TextColumn::Optional,
    )
    .is_some()
}

/// A park after a watchdog cut never lifts a paused goal. Its job reads
/// runnable only because recovery is about to start the successor turn, and a
/// goal set active on the idle thread would start a provider turn racing that
/// successor (codex-contract `interrupt_does_not_continue_an_active_goal`).
/// The goal is still read, and an operator's goal-off intent still pauses it.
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

/// Journal a completed workflow-parented ephemeral call's result under its
/// `(workflow_run_id, ordinal)` key, then drop the pending link. A clean exit
/// with an artifact journals the validated result (a later replay returns it
/// with no spawn); any other outcome journals a failure (replays as `null`). A
/// call with no journal link (an ordinary call, or a workflow call that hit the
/// journal) is a no-op. All errors are logged and swallowed.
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
            // The return artifact IS the call's completion contract: if it was
            // written, journal Success with that payload regardless of the run's
            // terminal STATUS. A CLI stream that crashed AFTER the artifact landed
            // (CAIRN-2677 bug 1) must replay as the result, not `null` — believing
            // the exit type over the artifact is exactly what lost a finished
            // call's result. Only a terminal run that produced NO artifact journals
            // a Failure (replays as `null`), mirroring the `?wait` terminal mapping.
            // The call's artifact lives in the run's owning database (a team run in
            // its replica); route to it rather than assuming private.
            let owning = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .unwrap_or_else(|_| dbs.local.clone());
            // Scoped to the call's CONTRACTED return artifact (not any artifact
            // the run wrote), so an unrelated named artifact can never journal a
            // false Success (CAIRN-2677).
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

/// Reap a completed one-shot `CallTool` child instead of leaving it warm.
///
/// A call child is created for an ephemeral agent call (a `write` to a node's
/// calls collection); it produces a single result artifact and is never
/// resumed, so its turn end is its end (CAIRN-2543). Reaping finalizes the
/// run, and that finalize is the call's settlement: it terminalizes the job
/// from its run and artifact (a call that ended without its `return` fails
/// there, since no re-prompt is owed), releases the call-admission slot,
/// journals a workflow call's result and resumes the caller. So the reap
/// follows any ended turn, not only one that left the job terminal, and holds
/// off only while the call is still waiting (its head turn yielded on a wait).
/// The kill is detached so it never blocks the turn end.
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

/// Terminalize a node-less delegated child (an ephemeral call, a workflow, or a
/// packet-less cross-node task) whose status the execution sweep can't derive,
/// so the `try_resume_delegated_parent`
/// that follows resolves its packet and wakes the suspended caller in this same
/// finalize pass.
///
/// `recompute_job` reduces only recipe-node-backed jobs; a pre-materialized
/// node-less child (`recipe_node_id IS NULL`) is invisible to the sweep, so
/// without this its job stays `running` after its run finalizes and a durably
/// suspended caller hangs forever (CAIRN-2559). Fail-closed: a failure here
/// would silently strand the caller, so it is logged at `error`, not `warn`.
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

/// A delegated task owes its parent a `return`: settle a turn end that left it
/// unwritten (`execution::delegation::settle_missing_return`). Runs after the
/// recompute that derives the missing output Blocked and before the idle flush
/// that delivers a re-prompt it queues. An abandonment is recomputed here, so
/// the failure it derives reaches the parent resume and the inline waiters that
/// follow in the same turn end. False when the settlement could not be made,
/// so the turn end can retry it.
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

/// A recipe node owes its declared terminal artifact: settle a turn end that
/// left it unwritten (`execution::handoff_followup`). Same placement as
/// [`settle_missing_return`]: after the recompute that derives the missing
/// output Blocked, before the idle flush that delivers the steer it queues.
/// False when the settlement could not be made.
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

/// Wake a delegated parent whose turn was suspended waiting on this job's run.
///
/// Called on every warm turn end and every run finalization (exit, crash, or a
/// re-finalization of an already-settled run). The resume self-gates: it only
/// proceeds when the job maps to a delegated packet whose siblings are all
/// terminal, and its claim delivers at most once, so calling it for a
/// non-delegated job, a partially-complete batch, or a second time is a cheap
/// no-op.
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

/// True when the run belongs to a delegated task (its job has a `parent_job_id`).
///
/// True when a genuinely fatal turn failure must be finalized TERMINALLY (turn
/// Failed → job Failed) rather than left as a resumable interruption.
///
/// Two kinds qualify. A delegated TASK (its job has a `parent_job_id`) has a
/// suspended parent blocked on the resume gate that needs a terminal answer. A
/// WORKFLOW node — delegated OR standalone (CAIRN-2651) — must map an
/// exit-0-without-artifact / non-zero exit to `Failed`, holding the documented
/// completion mapping identically; a standalone workflow has NULL
/// `parent_job_id` yet is a terminal top-level run, not a resumable agent job.
/// Every other top-level agent job stays resumable (the existing
/// `finalize_run(Crashed)` interruption).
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

/// Whether `run_id` belongs to a one-shot whose caller waits on the run's end
/// (a workflow run or an ephemeral call), so a provider failure ends the run
/// instead of pausing its session. A run with no job is treated as one.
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

/// Finalize a run that hit an unrecoverable backend turn failure.
///
/// For a delegated TASK run (the job has a `parent_job_id`), the turn is marked
/// terminally `Failed` so the job derives `Failed`, the delegated packet
/// resolves `Failed`, and the suspended parent resumes with the error instead
/// of hanging in `running` forever. For a top-level JOB run, the failure is a
/// resumable interruption (the existing `finalize_run(Crashed)` path,
/// unchanged): a job can be resumed by the user or by re-advancement, and only
/// a task has a blocked parent that needs a terminal answer.
///
/// Backends call this on a *genuinely fatal* turn failure (an `Err` from the
/// owned loop, an unrecoverable Codex error). Recoverable crashes (rate limits,
/// process death) keep calling `finalize_run(Crashed)` directly and stay
/// resumable regardless of task-vs-job.
pub fn fail_run(orch: &Orchestrator, run_id: &str, reason: &str) {
    fail_run_with_cause(orch, run_id, reason, None);
}

/// [`fail_run`] for a failure whose cause the caller knows. `reason` stays the
/// stable exit reason; `cause` is the prose a parent is told, kept on the run
/// by [`record_run_cause_if_active`] before the run is finalized, so the parent
/// that finalization resumes reads it. `None` keeps the generic report.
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
        // Top-level agent job: keep the resumable-interrupt behavior unchanged.
        finalize_run(orch, run_id, RunStatus::Crashed);
        return;
    }

    // Mark the live turn terminally Failed before finalize. `apply_turn_outcome`
    // accepts Running or Pending; once the turn is `failed` (terminal),
    // `finalize_run`'s `turn_state == "running"` branch is false and its `else`
    // re-applies Failed as a no-op (`from == outcome`).
    let turn_id = orch
        .process_state
        .get_current_turn_id(run_id)
        .or_else(|| current_turn_id_for_run(orch, run_id));
    if let Some(turn_id) = turn_id {
        // The run ends here and its turn ends `failed`, which finalization's
        // cut-off gate does not read as cut off, so the calls it left open are
        // answered now, while the turn is still the one that made them.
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

/// Record why a still-active run failed, only if it is still active.
///
/// Returns whether the run was `Starting`/`Live` and so is this caller's to
/// settle. A run another path already settled (a kill, the reaper, a user
/// stop) keeps the cause that path wrote; the caller then must not finalize it
/// again. The first cause recorded on a run is its cause: a later one, a
/// repeated terminal callback or another owner's, never replaces it. `None`
/// for `exit_reason` leaves the exit reason to the caller's own finalization.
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

/// Record the disposition and its explanation together under job launch authority.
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
                // A host may have died after recording the cut and before
                // closing transport. Reclaim it without appending another line.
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

/// Keep `cause` as the reason a still-active run is failing, before anything
/// settles on its failure. The cause is made safe first
/// ([`cairn_core_base::security::sanitize::failure_cause`]): it reaches another agent's
/// prompt. Written through [`record_run_failure_if_active`], so a run another
/// owner already settled, or one that already carries a cause, keeps its own.
pub fn record_run_cause_if_active(orch: &Orchestrator, run_id: &str, cause: &str) {
    let Some(cause) = cairn_core_base::security::sanitize::failure_cause(cause) else {
        return;
    };
    if let Err(error) = record_run_failure_if_active(orch, run_id, None, &cause) {
        log::warn!("Failed to record the failure cause of run {run_id}: {error}");
    }
}

/// Settle a turn that ended because its provider account is depleted.
///
/// The turn is interrupted, never completed: the account produced no finished
/// work, so recompute must not derive the job Complete or advance the DAG. With
/// a tool call in flight it waits for an explicit continue, as a hold would;
/// otherwise a later wake may continue it. The spent credentials' process is
/// stopped first, so a flushed delivery cold-launches on whatever account the
/// session pin names by then — the caller persists health and the pin first.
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
    // The turn already ended depleted, which finalization's cut-off
    // gate does not read as cut off: answer the calls the stopped process left
    // open here, before finalization can flush a delivery into a successor.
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
    finalize_killed_run(orch, run_id, status, None);
}

/// [`finalize_run`] for a run a deliberate kill ended: a turn the kill cut off
/// while it was still running ends `interrupted` with `cut_off` rather than by
/// the exit's status (`super::kill_cut_off_reason`). `None` is an ordinary
/// finalization.
pub(crate) fn finalize_killed_run(
    orch: &Orchestrator,
    run_id: &str,
    status: RunStatus,
    cut_off: Option<TurnEndReason>,
) {
    if let Err(error) = finalize_run_inner(
        orch,
        run_id,
        status,
        FinalizeEffects::Ordinary,
        cut_off,
        None,
        None,
    ) {
        log::error!("Failed to finalize run {run_id}: {error}");
    }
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

/// Which of finalization's side effects a terminal run gets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FinalizeEffects {
    /// Everything.
    Ordinary,
    /// Terminalize the run and release what it held, and nothing else. An
    /// operator Compact owns this job's continuation: it settled the turns
    /// itself, re-derives the job itself, and launches the successor session
    /// itself. The ordinary effects would each fight it — a turn-end check wave
    /// for a session being discarded, a delegated-parent wake, and an idle flush
    /// that resumes the job, which from this thread would re-enter the job
    /// launch lock the Compact is holding.
    OperatorCompact,
}

/// Finalize a crashed turn whose automatic successor the caller is about to
/// launch, reporting a failure rather than logging it. The operator's
/// "agent failed" entry is derived from the job's current turn, so the
/// successor turn resolves it on its own; a successor that never launches
/// leaves it open, which is the truth.
pub fn finalize_run_for_recovery(
    orch: &Orchestrator,
    run_id: &str,
    status: RunStatus,
) -> Result<(), String> {
    // The watchdog killed the process to continue the job in a successor; a
    // turn it cut off is the watchdog's, not a crash, whichever of the abort
    // and the exit Cairn saw first.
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

/// Finalize a run an operator Compact killed. See
/// [`FinalizeEffects::OperatorCompact`].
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

/// A terminal report carries its accepted turn through finalization; no callback
/// can redirect settlement to a newly attached turn.
struct TerminalCompletionClaim<'a> {
    turn_id: Option<String>,
    changes: Vec<serde_json::Value>,
    lost_call_changes: Vec<serde_json::Value>,
    publish: Box<dyn FnOnce() + 'a>,
}

/// Claim terminal completion under the same authority as successor launch.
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
            // Keep the cause before terminal persistence can resume the parent.
            if status == RunStatus::Crashed {
                if let Some(cause) = cause {
                    record_run_cause_if_active(orch, run_id, cause);
                }
            }
        }
        if retry_terminal.is_none() || terminal_claim.is_none() {
            changes.push(settle_finalized_run(orch, run_id, status.clone())?);
        }
        // Release only its accepted occupancy, not
        // the success effects of a warm turn end. A one-shot startup may already
        // be idle, in which case the untracked compare-release is a no-op.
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
        // The run is terminal, but the turn remains active: cold successor
        // admission must wait until its prompt can include every lost answer.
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
        // Only this claim's fixed turn is settled. A concurrent terminal cause
        // remains authoritative; never rediscover the job's mutable head.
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
        // A transient persistence error must not strand an active turn on the
        // already-terminal run. Retry against the same fixed turn, never a head.
        if let Err(error) = settle().or_else(|_| settle()) {
            log::error!("Cannot settle claimed terminal turn for {run_id}: {error}");
            if retry_terminal.is_some() {
                return false;
            }
        }
        if retry_terminal.is_some() {
            // If the host stops during settlement, keep the run eligible for
            // the boot sweep until its turn disposition is durable.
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
        // End native continuation without discarding the stored session or its
        // provider thread ID, so an explicit continuation can resume it.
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

/// The exit reason to answer `turn_id`'s open calls with, when this
/// finalization is the end of the process that was serving that turn. Paths
/// that end the turn themselves before finalizing (provider depletion, a
/// delegated `fail_run`) settle their calls explicitly instead. Here: the
/// turn is still running under a kill (`cut_off`) or a crash, or a stop or the
/// watchdog interrupted it and the kill that followed is ending its process.
///
/// `None` for a clean exit, whose turn finished its calls; for a host shutting
/// down, whose boot sweep answers them as a restart; and for an operator
/// Compact, which discards the session the calls belong to.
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

/// Persist a run transition without publishing under launch authority.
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

/// `cut_off`, when a deliberate kill names one, is the end reason of a turn
/// still running when the run is finalized, whatever the exit's status.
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
    // A finalized run's agent must not keep acting through the HTTP MCP
    // endpoint. First, so every terminal path below (the already-finalized
    // re-entry and the superseded fence included) passes through it; it is
    // idempotent.
    orch.run_bearers
        .revoke_run(run_id, &format!("finalized ({status})"));
    // A pooled Codex server's bearer outlives this run, so it is the run's
    // thread bindings that must stop answering for it.
    orch.codex_pool.release_run(run_id);
    // Finalization ends this physical process lifetime, so its generation-fenced
    // provider-runtime claim is released before any teardown below can drop the
    // handle that carries it.
    release_process_admission(orch, run_id);
    // Clean up this run's assembled system prompt, which lives in its job's
    // scratch residence.
    if let Some(job_id) = job_id_for_run(orch, run_id) {
        crate::orchestrator::session::cleanup_prompt_file(
            &crate::scratch::job_scratch_dir(&job_id),
            run_id,
        );
    }

    // Compact already holds the root's authority; descendants acquire their
    // own lock (parent before child). No draining or publication holds a lock
    // acquired here. Generic finalization reserves the same fixed-turn marker
    // so an owned report cannot overtake its unlocked settlement phase. A kill
    // arriving after this reservation only tears down transport; the first
    // finalizer retains its disposition rather than adopting the later cause.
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
    let retry_terminal = run_exit_reason(orch, run_id)
        .as_deref()
        .and_then(CodexRetryTerminal::from_exit_reason);
    let status = if retry_terminal.is_some() {
        RunStatus::Crashed
    } else {
        status
    };
    let mut generic_claim = None;
    let mut generic_changes = Vec::new();

    // Finalize the current turn based on run outcome.
    // Primary: in-memory process state. Fallback: the turn durably stamped with
    // this run id (covers crashes where the process was never registered or was
    // already deregistered). Never follow jobs.current_turn_id here: resume
    // publishes its successor before rotating the old process, so the job head
    // may already belong to the next run when this exit is finalized.
    let turn_id = if let Some(claim) = claim {
        // A call slot release also reaps its process by run ID. Do this before
        // any completion publication can replace that registration.
        crate::execution::jobs::on_call_run_finalized(orch, run_id);
        // All lost-call answers and cleanup precede the first notification,
        // which may synchronously attach a successor.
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
    // Eviction ends the physical run, not the held work. In particular it must
    // not journal a result, publish a check wave, or wake a waiting parent.
    if provider_held {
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
    // Answered before the turn is terminalized below, and before anything this
    // finalization sets off can launch a successor whose prompt must carry the
    // answers.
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
            // A terminal turn is authoritative even when its owning process exits
            // later. Terminal tools complete the turn before the retained provider
            // process reaches EOF, and watchdog recovery can race that handoff.
            // Finalization still owns the run/session/job cleanup below, but must
            // never rewrite an already-settled turn to match the later process exit.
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

    // Turn and run persistence share launch authority; their notifications and
    // all lifecycle callbacks run only after releasing the generic claim.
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
        // A real exit still owes the call ledger its release. The run may have
        // been settled by something that never saw a process (the stale-run
        // sweep, the boot reconcile) while the process was still spawning; this
        // exit is then the only event that will ever release its slot and stop
        // it. Idempotent when the first finalize already did both.
        crate::execution::jobs::on_call_run_finalized(orch, run_id);
        crate::execution::jobs::replacement::retire_held_for_terminal_run(orch, run_id);
        // The same settlers never journal a workflow call either, so its link
        // can outlive its run. Journal it here; a no-op once the link is gone.
        maybe_journal_call_result(orch, run_id, job_id_for_run(orch, run_id).as_deref());
        // Still emit run-completed so task handlers waiting on this event are unblocked.
        let _ = orch
            .services
            .emitter
            .emit("run-completed", serde_json::json!(run_id));
        let _ = orch.run_completions.send(run_id.to_string());
        // A run settled by something that never saw its process (the stale-run
        // sweep, the boot reconcile) may belong to a delegated child whose
        // parent is still parked; this exit can be the last chance to wake it.
        try_resume_delegated_parent(orch, run_id);
        // Likewise flush any direct still queued against the run, so a parent
        // isn't left unaware of a stuck child (CAIRN-1297).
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
    // A prepared replacement run that ended without starting can no longer
    // adopt the Claude process held for it.
    crate::execution::jobs::replacement::retire_held_for_terminal_run(orch, run_id);

    // CAIRN-4665, enforcement point 5: the last line of defence, for the
    // completion callback itself.
    //
    // A superseded run terminalizes and stops there. It must NOT run the
    // ordinary finalize side effects: `recompute_job` would flip the job's
    // status back off `cancelled` and re-derive it as running work; the turn-end
    // check spawn would arm a wave for an attempt nobody owns; the settled edge
    // would route it; and `flush_pending_directs_on_idle` would resume the very
    // node the fence exists to keep asleep. That set of effects is exactly the
    // resurrection this whole change prevents, reached from the one direction
    // that does not pass through turn admission.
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

    // Release this run's call-admission slot (if it held one) and start the next
    // queued call. No-op for uncapped/non-call runs; idempotent. Tied to the
    // finalize choke so a crashed/killed call cannot leak its slot.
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

    // Journal a workflow-parented call's result on completion (CAIRN-2498), so a
    // host-restart replay of the workflow short-circuits this ordinal instead of
    // re-running the call. The link is deleted after storing, so a re-entry
    // journals only a run some other path settled without finalizing.
    // Best-effort: a journal failure never affects the run.
    maybe_journal_call_result(orch, run_id, job_id.as_deref());

    if had_active_turn {
        // Job status is a derived projection. The turn outcome was already
        // recorded above (Complete on clean exit, Failed/Interrupted on crash);
        // recompute derives the job's status from it — Complete, Blocked (open
        // approval checkpoint), or Failed — and cascades + advances the DAG.
        // This is purely mechanical now; finalize_run no longer decides outcomes.
        if let Some(job_id) = job_id.clone() {
            // Turn-end project checks (when:idle/when:review), detached so the
            // suite never blocks the turn from ending. Claimed BEFORE
            // `recompute_job` so the recompute review-readiness hook sees this
            // job's checks in-flight and defers rather than racing the launch and
            // pushing a premature parent review (CAIRN-2483). Mirrors the
            // warm-transition turn-end caller above.
            spawn_turn_end_checks(orch, &job_id, turn_id.as_deref());
            spawn_checks_settled_edge(orch, &job_id);
            // Timed like a tail step, though finalization's effects stay here:
            // they run on process exit, with no stream left to starve.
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
            // Turn-end on any terminal run outcome (clean exit or crash): the
            // agent is idle now. The recompute above may have flipped status
            // to terminal (→ Resolved) or left attention pointing at the next
            // human action (→ AgentIdleWithWork). Either way, the long-poll
            // hears about it through this fact rather than the recompute-sweep
            // poke this work removes.
            emit_for_turn_end(orch, &job_id);
            // Run-terminal idle: flush any directs/side-channel notices still
            // pending for this run so a queued child-attention update is not
            // stranded when the run never takes another turn (CAIRN-1297).
            if retry_terminal.is_none() {
                if let Err(error) =
                    crate::messages::delivery::flush_pending_directs_on_idle(orch, run_id)
                {
                    log::warn!("run-terminal queued delivery flush failed: {error}");
                }
            }
        }
    } else if let Some(ref job_id) = job_id {
        // A node-less ephemeral CALL establishes no DB turn, so `had_active_turn`
        // is false and the turn-driven reduction above never runs for it — yet its
        // job row must still terminalize from its run outcome + return artifact, or
        // it spins `running` forever and the monitoring panel shows a stuck call
        // even after the work is done (CAIRN-2677 bug 2). `reduce_delegated_child_job`
        // keys on the artifact (the call's completion contract) for a turn-less
        // child, so this is correct on a clean exit and on a crashed stream that
        // still landed the artifact. `try_resume_delegated_parent` below then wakes
        // any suspended caller against the now-terminal job.
        reduce_nodeless_delegated_child(orch, job_id);
        log::info!(
            "Run {} exited without an active turn; reduced node-less child {} from run + artifact",
            &run_id[..run_id.len().min(8)],
            &job_id[..job_id.len().min(8)]
        );
    }

    // Wake a suspended delegated parent on any terminal outcome (exit or crash):
    // a crashed child still resolves its packet to Failed, and the parent should
    // resume with that failure rather than hang. resume_... self-gates on the
    // packet/sibling terminal state.
    try_resume_delegated_parent(orch, run_id);

    // Emit run completed event (frontend)
    let _ = orch
        .services
        .emitter
        .emit("run-completed", serde_json::json!(run_id));

    // Signal run_completions broadcast (unblocks handle_task waiters)
    let _ = orch.run_completions.send(run_id.to_string());

    // Crash observability, and the decision to self-heal a native resume the
    // backend reported unresolvable.
    let reseed_fallback = if status == RunStatus::Crashed && retry_terminal.is_none() {
        handle_session_crash(orch, run_id)
    } else {
        None
    };

    // Last statement: the fallback opens a NEW turn on this job, so the job's
    // derived state (recompute, DAG advance, turn-end emits above) must have
    // settled before it runs.
    if let Some(plan) = reseed_fallback {
        spawn_digest_reseed_fallback(orch, plan);
    }
    first_error.map_or(Ok(()), Err)
}

/// `runs.exit_reason` for a run whose execution stopped owning its issue's
/// attempt. Distinct from a crash so the row says the death was caused.
const EXIT_REASON_SUPERSEDED: &str = "superseded";

/// The refusal text for a run whose execution no longer owns its issue, or
/// `None` when it may finalize normally.
///
/// Fails CLOSED like the other canonical-fence sites: if the lineage cannot be
/// read, the ordinary side effects are skipped rather than risking a recompute
/// that revives a fenced job.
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

/// A crashed run whose native resume or fork source the backend could not
/// resolve, and the job that should be reseeded from its transcript digest to
/// recover.
pub struct DigestReseedFallback {
    pub job_id: String,
    pub session_id: String,
}

/// Which crashed run earns the digest-reseed fallback.
///
/// A resume and a fork both hand the backend a native conversation to replay,
/// so both can find it gone (a fork's source transcript can vanish between the
/// launch's check and the spawn). A run that started fresh replays nothing, so
/// the start-mode check is belt-and-braces on top of the typed reason. Pure so
/// the matrix is unit-testable without a database.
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

/// Claim the one-shot fallback slot for a session identity.
///
/// Insert-and-check: only the caller that wins the insert schedules. Returns
/// false when this session was already handed to the fallback.
fn claim_reseed_fallback(
    attempted: &std::sync::Mutex<std::collections::HashSet<String>>,
    session_id: &str,
) -> bool {
    let mut attempted = attempted.lock().unwrap();
    attempted.insert(session_id.to_string())
}

/// The exit reason a launch guard records on a run it inserted and then
/// abandoned before any process attached to it.
pub const LAUNCH_ATTACH_FAILED_EXIT_REASON: &str = "launch_attach_failed";

/// React to a crashed run's session context.
///
/// Always logs a crashed resume for operator visibility. When the backend
/// recorded [`BackendFailure::SessionUnresolvable`], claims the one-shot
/// per-session fallback slot and returns the plan for the caller to schedule.
/// The user is told why at the reconstruction itself: the plan's launch writes
/// a `digest_reseed` session boundary whose reason is `session_unresolvable`.
///
/// [`BackendFailure::SessionUnresolvable`]: crate::backends::BackendFailure::SessionUnresolvable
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
        // A launch refused before any process attached never touched the
        // session, so it says nothing about whether the session is valid.
        if exit_reason.as_deref() == Some(LAUNCH_ATTACH_FAILED_EXIT_REASON) {
            log::info!(
                "Resume run {} for session {} was refused before a process attached; \
                 the session was not used",
                &log_run_id[..log_run_id.len().min(8)],
                &session_id[..session_id.len().min(8)]
            );
            return None;
        }
        // Still the right observability for a resume that died for some other
        // reason — that one has no automatic recovery.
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

/// Drive the claimed fallback on its own thread.
///
/// A thread is required: `finalize_run` runs on the backend's reader thread,
/// and the continuation does blocking database work and spawns a process.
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

/// Launch the digest reseed a claimed fallback planned.
///
/// [`recover_unresolvable_session_from_digest`] shares its body with the manual
/// **resume from digest** control, so the automatic recovery and the manual one
/// stay one implementation — including its `head_turn_active_sync` guard, which
/// declines if a user continuation raced in first. What differs is only the
/// boundary's reason, which is how the user learns this rebuild was a recovery.
///
/// [`recover_unresolvable_session_from_digest`]: crate::execution::jobs::recover_unresolvable_session_from_digest
pub fn run_digest_reseed_fallback(orch: &Orchestrator, plan: &DigestReseedFallback) {
    if let Err(error) =
        crate::execution::jobs::recover_unresolvable_session_from_digest(orch, &plan.job_id)
    {
        // Nothing was rotated (an empty digest fails before any mutation), so
        // the turn stays crashed. The claim is not released: retrying will not
        // fix it.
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
        // A fresh run passes no --resume flag, so it cannot have failed to
        // resolve one. This is what structurally bounds the loop.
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
        // The pre-existing crashed-resume warning still covers these; they have
        // no automatic recovery.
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
        // A distinct session identity — including the one a reseed rotates to —
        // gets its own attempt.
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

    /// CAIRN-3437: the settled-checks edge must be evaluated AFTER
    /// `spawn_turn_end_checks`, for the mirror-image reason. A turn's completion
    /// and the arming of its wave are two steps of one hook, and asking whether
    /// the lanes have settled between them sees an idle node with no wave in
    /// flight — which reads exactly like a node whose wave died. Reordering
    /// these two lines would report every lane about to run as one that never
    /// will, and wake a watching orchestrator to act on it.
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

    /// The parent wake and the inline waiters' broadcast must observe the
    /// child's recomputed status, so both follow the recompute in the tail.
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

    /// CAIRN-3104: the digest-reseed fallback opens a NEW turn on the job, so it
    /// must be scheduled only after `recompute_job` and the turn-end emits have
    /// settled the job's derived state. Guarded structurally for the same reason
    /// as the check above — a silent reorder would race the new turn against the
    /// recompute of the crashed one.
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
