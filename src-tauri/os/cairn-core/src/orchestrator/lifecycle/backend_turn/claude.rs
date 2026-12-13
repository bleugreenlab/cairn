//! Claude Result policy after the reader has persisted the provider event.

use crate::agent_process::completion::ClaudeTurnOutcome;
use crate::models::{RunStatus, TurnEndReason, TurnState};
use crate::orchestrator::lifecycle::{finalize_run, transition_to_warm_state};
use crate::orchestrator::session::insert_error_event;
use crate::orchestrator::Orchestrator;
use crate::services::EventEmitter;
use cairn_models::interface::session::InterruptCause;
use std::sync::Arc;

pub use cairn_session::agent_process::completion::ClaudeTurnContext;

pub fn apply_claude_turn_completion(
    orch: &Orchestrator,
    emitter: &Arc<dyn EventEmitter>,
    run_id: &str,
    session_id: Option<&str>,
    outcome: ClaudeTurnOutcome,
    context: ClaudeTurnContext,
) {
    if context.terminal_tool_completed && super::super::finish_resolution_response(orch, run_id) {
        return;
    }
    // A committed terminal tool is authoritative even when its cleanup Result
    // reports an error. This precedes the delayed-ack path, matching the reader.
    if !context.terminal_tool_completed {
        match outcome {
            ClaudeTurnOutcome::Failed { message } => {
                if context.terminal_interrupt_ack_pending {
                    // A successor (for example a follow-up) may already be
                    // running on this process. The acknowledgement owns no turn.
                    log::info!("Swallowed terminal-tool interrupt ack for run {} (work turn already warmed)", &run_id[..run_id.len().min(8)]);
                    return;
                }
                // The watchdog interrupted this turn after its tool results
                // and continues the job on this process: the abort cuts the
                // turn off, it is not a failure of the turn or the provider.
                if crate::backends::stdin::take_answered_interrupt_cause(
                    &orch.process_state,
                    run_id,
                ) == Some(InterruptCause::WatchdogPostTool)
                {
                    settle_watchdog_interrupt(orch, emitter, run_id);
                    return;
                }
                // A provider depletion never reaches here: the reader hands it
                // to the usage-limit hold instead of completing the turn.
                if was_host_interrupted(orch, run_id) {
                    warm_and_emit(orch, emitter, run_id, None);
                } else {
                    insert_error_event(orch, run_id, session_id, &message);
                    settle_provider_failure(orch, emitter, run_id);
                }
                return;
            }
            ClaudeTurnOutcome::Completed => {}
        }
    }

    // A delegated task's turn end is a turn end like any other: the run stays
    // live while its process is held, so a re-prompt or follow-up turn the
    // warm transition delivers runs on a live run. `finalize_run` is for the
    // process actually ending (EOF, kill, reap).
    warm_and_emit(orch, emitter, run_id, None);
}

/// The work boundary precedes the delayed CLI interrupt acknowledgement.
pub fn apply_claude_artifact_handoff(
    orch: &Orchestrator,
    emitter: &Arc<dyn EventEmitter>,
    run_id: &str,
) {
    if super::super::finish_resolution_response(orch, run_id) {
        return;
    }
    warm_and_emit(orch, emitter, run_id, Some(TurnEndReason::ArtifactHandoff));
}

/// A terminal error `Result` ends the provider's turn, not the CLI, which goes
/// on reading stdin for the next one. The turn ends `interrupted` with
/// `provider_failure` and the process is parked warm, as a Codex provider
/// failure is, so the job's next launch reuses it and the work stays
/// resumable.
///
/// A one-shot run (a workflow, an ephemeral call) is never continued, so its
/// run ends `crashed` and its process is stopped with it. Finalizing a run
/// does not stop its process by itself: a finalized run whose CLI stayed
/// registered kept occupying its session, and admission refused every relaunch
/// of that session until the runner next shut down (cairn/9126).
fn settle_provider_failure(orch: &Orchestrator, emitter: &Arc<dyn EventEmitter>, run_id: &str) {
    if !super::super::finalize::run_is_one_shot(orch, run_id) {
        if let Some(identity) = orch.process_state.capture_process_identity(run_id) {
            let owner = orch
                .process_state
                .capture_turn_owner_for_identity(&identity);
            if super::super::finalize::release_owned_completion(
                orch,
                &identity,
                owner.as_ref(),
                Some((TurnState::Interrupted, Some(TurnEndReason::ProviderFailure))),
                super::super::common::FailureOwner::Operator,
            ) {
                if let Some(job_id) = super::super::common::job_id_for_run(orch, run_id) {
                    if let Err(error) = crate::execution::advancement::recompute_job(orch, &job_id)
                    {
                        log::error!("Failed to recompute provider-failed job {job_id}: {error}");
                    }
                }
                let _ = emitter.emit(
                    "run-turn-completed",
                    serde_json::json!({"run_id":run_id,"is_warm":true}),
                );
                if let Err(error) =
                    crate::messages::delivery::flush_pending_directs_on_idle(orch, run_id)
                {
                    log::warn!("provider-failure queued delivery flush failed: {error}");
                }
                return;
            }
        }
    }
    finalize_run(orch, run_id, RunStatus::Crashed);
    crate::orchestrator::lifecycle::release_and_stop_process(orch, run_id);
}

/// Settle the turn an acknowledged watchdog interrupt ended as cut off by the
/// watchdog, and park the process warm for the recovery's successor turn.
fn settle_watchdog_interrupt(orch: &Orchestrator, emitter: &Arc<dyn EventEmitter>, run_id: &str) {
    let Some(identity) = orch.process_state.capture_process_identity(run_id) else {
        return;
    };
    let owner = orch
        .process_state
        .capture_turn_owner_for_identity(&identity);
    if super::super::finalize::transition_owned_completion_to_warm(
        orch,
        &identity,
        owner.as_ref(),
        Some((
            TurnState::Interrupted,
            Some(TurnEndReason::WatchdogRecovery),
        )),
    ) {
        let _ = emitter.emit(
            "run-turn-completed",
            serde_json::json!({"run_id":run_id,"is_warm":true}),
        );
    }
}

fn warm_and_emit(
    orch: &Orchestrator,
    emitter: &Arc<dyn EventEmitter>,
    run_id: &str,
    reason: Option<TurnEndReason>,
) {
    transition_to_warm_state(orch, run_id, reason);
    let _ = emitter.emit(
        "run-turn-completed",
        serde_json::json!({"run_id":run_id,"is_warm":true}),
    );
}

/// The host parks a process warm after sending an interrupt. The subsequent
/// error Result or EOF is transport cleanup rather than a new failure.
///
/// Warm, not merely `Idle`: a launch whose first turn has not begun yet is
/// `Idle` as well, and a CLI that dies in that window (a refused start) died on
/// its own.
pub fn was_host_interrupted(orch: &Orchestrator, run_id: &str) -> bool {
    orch.process_state.is_warm(run_id)
}
