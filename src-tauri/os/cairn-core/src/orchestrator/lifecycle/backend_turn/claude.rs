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
                    // Claude's existing failure contract leaves the turn
                    // resumable; Codex/HTTP task-aware failure is different.
                    finalize_run(orch, run_id, RunStatus::Crashed);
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
