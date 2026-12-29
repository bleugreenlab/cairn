use crate::agent_process::completion::ClaudeTurnOutcome;
use crate::agent_process::process::{ProcessIdentity, ProcessTurnOwner};
use crate::models::{RunStatus, TurnEndReason, TurnState};
use crate::orchestrator::lifecycle::{finalize_run, transition_to_warm_state, ProcessAfterTurn};
use crate::orchestrator::session::insert_error_event;
use crate::orchestrator::Orchestrator;
use cairn_core_base::services::EventEmitter;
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
    // WHY: A committed terminal tool outranks its cleanup Result, even when it reports an error.
    if !context.terminal_tool_completed {
        match outcome {
            ClaudeTurnOutcome::Failed {
                message,
                resume_note,
            } => {
                if context.terminal_interrupt_ack_pending {
                    log::info!("Swallowed terminal-tool interrupt ack for run {} (work turn already warmed)", &run_id[..run_id.len().min(8)]);
                    return;
                }
                if crate::backends::stdin::take_answered_interrupt_cause(
                    &orch.process_state,
                    run_id,
                )
                .is_some_and(|cause| cause.is_watchdog())
                {
                    settle_watchdog_interrupt(orch, emitter, run_id);
                    return;
                }
                if was_host_interrupted(orch, run_id) {
                    warm_and_emit(orch, emitter, run_id, None);
                } else {
                    settle_provider_failure(
                        orch,
                        emitter,
                        run_id,
                        session_id,
                        &message,
                        resume_note,
                    );
                }
                return;
            }
            ClaudeTurnOutcome::Completed => {}
        }
    }

    warm_and_emit(orch, emitter, run_id, None);
}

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

pub fn fail_owned_turn(
    orch: &Orchestrator,
    emitter: &Arc<dyn EventEmitter>,
    owner: &ProcessTurnOwner,
    session_id: Option<&str>,
    message: &str,
    process: ProcessAfterTurn,
) -> bool {
    let report = || {
        crate::orchestrator::session::insert_error_event_on_turn(
            orch,
            owner.run_id(),
            session_id,
            Some(owner.turn_id().to_string()),
            message,
        )
    };
    if super::super::finalize::run_is_one_shot(orch, owner.run_id()) {
        return fail_one_shot(
            orch,
            owner.process_identity(),
            Some(owner),
            "turn_failed",
            message,
            report,
        );
    }
    if !super::super::finalize::release_running_turn(
        orch,
        owner,
        (TurnState::Interrupted, Some(TurnEndReason::ProviderFailure)),
        super::super::common::FailureOwner::Operator,
        process,
    ) {
        return false;
    }
    report();
    follow_provider_failure(orch, emitter, owner.run_id());
    true
}

fn fail_one_shot(
    orch: &Orchestrator,
    identity: &ProcessIdentity,
    owner: Option<&ProcessTurnOwner>,
    exit_reason: &str,
    message: &str,
    report: impl FnOnce(),
) -> bool {
    use super::super::common::{current_turn_id_for_run, turn_state};
    let run_id = identity.run_id();
    // WHY: Calls run without a turn row; a turn the process does not own is not this failure's to settle.
    let settles_its_own_turn = match owner {
        Some(owner) => turn_state(orch, owner.turn_id()).as_deref() == Some("running"),
        None => current_turn_id_for_run(orch, run_id).is_none(),
    };
    let failed = settles_its_own_turn
        && super::super::finalize::finalize_owned_completion(
            orch,
            identity,
            owner,
            RunStatus::Crashed,
            Some(exit_reason),
            Some(message),
            report,
        );
    if failed {
        crate::orchestrator::lifecycle::release_and_stop_process(orch, run_id);
    }
    failed
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ProcessExit {
    pub code: Option<i32>,
    pub signal: Option<i32>,
}

const EXIT_STATUS_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

// WHY: A dying process closes its output a moment before it can be reaped.
fn process_exit(orch: &Orchestrator, run_id: &str) -> Option<ProcessExit> {
    let child = orch
        .process_state
        .processes
        .lock()
        .ok()?
        .get(run_id)?
        .child
        .clone();
    let deadline = std::time::Instant::now() + EXIT_STATUS_WAIT;
    loop {
        match child.lock().ok()?.as_mut()?.try_wait() {
            Ok(Some(status)) => {
                return Some(ProcessExit {
                    code: status.code(),
                    #[cfg(unix)]
                    signal: std::os::unix::process::ExitStatusExt::signal(&status),
                    #[cfg(not(unix))]
                    signal: None,
                })
            }
            Ok(None) if std::time::Instant::now() < deadline => {}
            _ => return None,
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

pub(crate) fn fail_dead_one_shot(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<&str>,
    message: impl FnOnce(Option<ProcessExit>) -> String,
) -> bool {
    use super::super::common::{job_id_for_run, run_exit_reason};
    if job_id_for_run(orch, run_id).is_none()
        || !super::super::finalize::run_is_one_shot(orch, run_id)
    {
        return false;
    }
    // WHY: A kill records its reason before it touches the process, and settles the run itself.
    let stop_owns_the_end = || run_exit_reason(orch, run_id).is_some();
    if stop_owns_the_end() {
        return true;
    }
    let exit = process_exit(orch, run_id);
    let sigterm = exit
        .is_some_and(|exit| cairn_common::process_exit::ended_by_sigterm(exit.code, exit.signal));
    if super::super::runner_is_stopping(orch, sigterm) {
        return false;
    }
    if stop_owns_the_end() {
        return true;
    }
    let Some(identity) = orch.process_state.capture_process_identity(run_id) else {
        return false;
    };
    let owner = orch
        .process_state
        .capture_turn_owner_for_identity(&identity);
    let message = message(exit);
    fail_one_shot(
        orch,
        &identity,
        owner.as_ref(),
        &TurnEndReason::Crash.to_string(),
        &message,
        || {
            crate::orchestrator::session::insert_error_event_on_turn(
                orch,
                run_id,
                session_id,
                owner.as_ref().map(|owner| owner.turn_id().to_string()),
                &message,
            )
        },
    )
}

fn follow_provider_failure(orch: &Orchestrator, emitter: &Arc<dyn EventEmitter>, run_id: &str) {
    let is_warm = orch.process_state.is_warm(run_id);
    if let Some(job_id) = super::super::common::job_id_for_run(orch, run_id) {
        if let Err(error) = crate::execution::advancement::recompute_job(orch, &job_id) {
            log::error!("Failed to recompute provider-failed job {job_id}: {error}");
        }
    }
    let _ = emitter.emit(
        "run-turn-completed",
        serde_json::json!({"run_id":run_id,"is_warm":is_warm}),
    );
    if let Err(error) = crate::messages::delivery::flush_pending_directs_on_idle(orch, run_id) {
        log::warn!("provider-failure queued delivery flush failed: {error}");
    }
}

fn settle_provider_failure(
    orch: &Orchestrator,
    emitter: &Arc<dyn EventEmitter>,
    run_id: &str,
    session_id: Option<&str>,
    message: &str,
    resume_note: Option<&str>,
) {
    let one_shot = super::super::finalize::run_is_one_shot(orch, run_id);
    let diagnostic = match resume_note.filter(|_| !one_shot) {
        Some(note) => format!("{message} {note}"),
        None => message.to_string(),
    };
    insert_error_event(orch, run_id, session_id, &diagnostic);
    if let Some(identity) = orch.process_state.capture_process_identity(run_id) {
        let owner = orch
            .process_state
            .capture_turn_owner_for_identity(&identity);
        if one_shot {
            if fail_one_shot(
                orch,
                &identity,
                owner.as_ref(),
                "turn_failed",
                message,
                || {},
            ) {
                return;
            }
        } else if super::super::finalize::release_owned_completion(
            orch,
            &identity,
            owner.as_ref(),
            Some((TurnState::Interrupted, Some(TurnEndReason::ProviderFailure))),
            super::super::common::FailureOwner::Operator,
        ) {
            follow_provider_failure(orch, emitter, run_id);
            return;
        }
    }
    finalize_run(orch, run_id, RunStatus::Crashed);
    crate::orchestrator::lifecycle::release_and_stop_process(orch, run_id);
}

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

pub fn was_host_interrupted(orch: &Orchestrator, run_id: &str) -> bool {
    orch.process_state.is_warm(run_id)
}
