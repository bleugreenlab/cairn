//! Writing to a live session.
//!
//! Every write goes through the [`SessionControl`] its launch registered on
//! the run's handle: the control already knows its provider, so nothing here
//! dispatches by backend name.

use crate::agent_process::process::{
    AgentProcessState, GoalPauseClaim, PauseIntent, SessionControl,
};
use cairn_models::interface::session::{
    ExactTurn, ExactTurnInterrupt, ExactTurnInterruptError, InputAuthor, InterruptCause,
    SessionInput,
};

/// Lock a run's control and goal claim, then call `f` with them.
fn with_session_control<T, F>(
    process_state: &AgentProcessState,
    run_id: &str,
    f: F,
) -> Result<T, String>
where
    F: FnOnce(&mut dyn SessionControl, &mut GoalPauseClaim) -> Result<T, String>,
{
    // Snapshot the handle. Never hold the process map during I/O.
    let control = {
        let processes = process_state.processes.lock().map_err(|e| e.to_string())?;
        processes
            .get(run_id)
            .ok_or_else(|| format!("Process not found: {run_id}"))?
            .goal_control()
    };
    control.with_control(f)
}

pub(crate) fn prepare_rewind(
    process_state: &AgentProcessState,
    run_id: &str,
    rewind: &cairn_models::interface::rewind::NativeRewind,
) -> Result<String, String> {
    with_session_control(process_state, run_id, |control, _claim| {
        control.prepare_rewind(rewind)
    })
}

pub(crate) use super::codex::{GoalObservation, GoalPauseCause, GoalReactivationResult};
use crate::agent_process::process::{GoalPause, JobPauseState};
use crate::execution::jobs::{GoalIntent, GoalReactivation, GoalReconciliation, JobRunnable};

/// A missing process (or one with no writable control) has no provider goal to
/// act on; callers treat it as nothing to do rather than a failure.
fn no_live_session(error: &str) -> bool {
    error.starts_with("Process not found:")
        || error == crate::agent_process::process::NO_SESSION_CONTROL
}

/// Pause a native Codex goal before a durable suspension is published.
/// Non-Codex backends have no provider-owned continuation to fence.
pub(crate) fn pause_goal_for_durable_wait(
    process_state: &AgentProcessState,
    run_id: &str,
    intent: PauseIntent,
) -> Result<Option<super::codex::DurableGoalPause>, String> {
    match with_session_control(process_state, run_id, |stdin, claim| {
        super::codex::pause_app_server_goal_for_durable_wait(stdin, claim, intent)
    }) {
        // No provider process means there is no provider-owned continuation to
        // fence. In-process tool loops and runs whose process entry has already
        // gone still need Cairn's durable wait just as they did before Codex
        // gained native goals.
        Err(error) if no_live_session(&error) => Ok(None),
        result => result,
    }
}

/// End the run's turn at its next tool boundary, and pause its native goal now.
///
/// The flag makes the boundary interrupt the turn. The pause cannot wait for
/// that boundary: Codex receives the tool's result first, and a turn that ends
/// on its own under an active goal is continued by the provider at once. The
/// claim is the one the boundary's own interrupt stakes, so the goal lifts when
/// the job next runs. A failed pause is logged and left to the boundary, which
/// pauses again before interrupting. `false` when the run has no process.
pub(crate) fn arm_terminal_handoff(process_state: &AgentProcessState, run_id: &str) -> bool {
    if !process_state.arm_terminal_tool(run_id) {
        return false;
    }
    match with_session_control(process_state, run_id, |control, claim| {
        super::codex::pause_app_server_goal_for_handoff(control, claim)
    }) {
        Ok(_) => {}
        Err(error) if no_live_session(&error) => {}
        Err(error) => log::warn!(
            "Could not pause the native goal of run {run_id} at its terminal handoff; the tool boundary pauses it: {error}"
        ),
    }
    true
}

pub(crate) fn restore_goal_after_failed_durable_wait(
    process_state: &AgentProcessState,
    run_id: &str,
    pause: Option<super::codex::DurableGoalPause>,
) -> Result<(), String> {
    // A wait that paused nothing has nothing to restore, and the session a
    // restore would reach may already be gone: a park stops it.
    if pause.is_none() {
        return Ok(());
    }
    with_session_control(process_state, run_id, |stdin, claim| {
        super::codex::restore_app_server_goal_after_failed_durable_wait(stdin, claim, pause)
    })
}

pub(crate) fn defer_codex_goal_turn(
    process_state: &AgentProcessState,
    run_id: &str,
    provider_turn_id: &str,
    intent: PauseIntent,
) -> Result<(), String> {
    with_session_control(process_state, run_id, |stdin, claim| {
        if super::codex::pause_goal_and_interrupt_provider_turn(
            stdin,
            claim,
            provider_turn_id,
            intent,
        )? {
            Ok(())
        } else {
            Err("Codex app-server stdin unavailable".to_string())
        }
    })
}

pub fn set_goal_objective(
    process_state: &AgentProcessState,
    run_id: &str,
    objective: &str,
) -> Result<bool, String> {
    with_session_control(process_state, run_id, |stdin, _claim| {
        super::codex::set_app_server_goal_objective(stdin, objective)
    })
}

/// Interrupt exactly the provider turn `provider_turn_id` of `run_id`, because
/// of `cause`, and wait (bounded) until the provider reports that turn ended,
/// leaving the process up. This is the one exact-turn interrupt: Codex sends
/// its app-server `turn/interrupt`; Claude sends the CLI's interrupt control
/// request (the one an operator Stop sends) and waits for the turn's `result`;
/// a session that cannot confirm the end of one named turn answers
/// [`ExactTurnInterruptError::Unsupported`], and the caller takes another way.
/// A run with no live control is a [`ExactTurnInterruptError::Delivery`] error.
pub(crate) fn interrupt_exact_turn(
    process_state: &AgentProcessState,
    run_id: &str,
    provider_turn_id: &str,
    cause: InterruptCause,
) -> Result<ExactTurnInterrupt, ExactTurnInterruptError> {
    let host_turn_id = process_state.get_current_turn_id(run_id);
    with_session_control(process_state, run_id, |control, _claim| {
        Ok(control.interrupt_exact_turn(
            ExactTurn {
                provider_turn_id,
                host_turn_id: host_turn_id.as_deref(),
            },
            cause,
        ))
    })
    .unwrap_or_else(|error| Err(ExactTurnInterruptError::Delivery(error)))
}

/// The cause of the interrupt the run's latest provider turn end answered,
/// taken once. `None` with no live control, or when no interrupt Cairn sent
/// was answered by that turn end.
pub(crate) fn take_answered_interrupt_cause(
    process_state: &AgentProcessState,
    run_id: &str,
) -> Option<InterruptCause> {
    with_session_control(process_state, run_id, |control, _claim| {
        Ok(control.take_answered_interrupt_cause())
    })
    .ok()
    .flatten()
}

/// Whether the run's provider is still serving `provider_turn_id`: `Some(false)`
/// once its reader has observed that turn end. `None` when nothing here can
/// answer: no process for the run, no control, or a provider that does not
/// track its turns this way.
pub(crate) fn provider_serves_turn(
    process_state: &AgentProcessState,
    run_id: &str,
    provider_turn_id: &str,
) -> Option<bool> {
    with_session_control(process_state, run_id, |stdin, _claim| {
        super::codex::app_server_serves_turn(stdin, provider_turn_id)
    })
    .ok()
    .flatten()
}

/// Separate an actual control send failure from failures before the send,
/// such as a missing control or a failed goal inspection.
#[derive(Debug, thiserror::Error)]
pub(crate) enum InputDeliveryError {
    #[error("{0}")]
    BeforeSend(String),
    #[error("{0}")]
    Refused(String),
}

impl From<InputDeliveryError> for String {
    fn from(error: InputDeliveryError) -> Self {
        match error {
            InputDeliveryError::BeforeSend(reason) | InputDeliveryError::Refused(reason) => reason,
        }
    }
}

/// Send a user message to a running agent process, speaking for `author`.
pub(crate) fn send_user_message(
    process_state: &AgentProcessState,
    run_id: &str,
    content: &crate::agent_process::stdin::MessageContent,
    session_id: &str,
    parent_tool_use_id: Option<&str>,
    author: InputAuthor,
) -> Result<(), InputDeliveryError> {
    with_session_control(process_state, run_id, |control, _claim| {
        Ok(control
            .send(&SessionInput {
                content,
                session_id,
                parent_tool_use_id,
                author,
            })
            .map_err(InputDeliveryError::Refused))
    })
    .map_err(InputDeliveryError::BeforeSend)?
}

/// Send a user message and, when the trigger, the job's runnability and the
/// operator's intent allow, lift the goal's pause once the message's turn has
/// started. One hold of the control and claim covers both, so no stop or
/// interrupt can stake a claim between the send and the lift.
#[allow(clippy::too_many_arguments)]
pub(crate) fn send_user_message_reactivating_goal(
    process_state: &AgentProcessState,
    run_id: &str,
    content: &crate::agent_process::stdin::MessageContent,
    session_id: &str,
    author: InputAuthor,
    trigger: Option<&GoalReactivation>,
    runnable: JobRunnable,
    intent: GoalIntent,
) -> Result<GoalReactivationResult, InputDeliveryError> {
    with_session_control(process_state, run_id, |control, claim| {
        Ok(super::codex::deliver_and_reactivate_app_server_goal(
            control,
            claim,
            &SessionInput {
                content,
                session_id,
                parent_tool_use_id: None,
                author,
            },
            trigger,
            runnable,
            intent,
        ))
    })
    .map_err(InputDeliveryError::BeforeSend)?
}

/// What the run's live control reported about the message it delivered
/// last, for its rewind checkpoint. Read under the same launch authority as
/// that delivery, so no other delivery has come between.
pub(crate) fn delivery_receipt(
    process_state: &AgentProcessState,
    run_id: &str,
) -> Option<cairn_models::interface::rewind::DeliveryReceipt> {
    with_session_control(process_state, run_id, |control, _claim| {
        Ok(control.delivery_receipt())
    })
    .ok()
    .flatten()
}

/// Inspect the live status and consume only the matching authorized claim,
/// within what the operator's goal intent allows.
pub(crate) fn reactivate_goal(
    process_state: &AgentProcessState,
    run_id: &str,
    trigger: Option<&GoalReactivation>,
    runnable: JobRunnable,
    intent: GoalIntent,
) -> Result<GoalReactivationResult, String> {
    with_session_control(process_state, run_id, |stdin, claim| {
        super::codex::reactivate_app_server_goal(stdin, claim, trigger, runnable, intent)
    })
}

/// Apply a change of the operator's goal intent to a live session: Off pauses
/// the goal now; On reactivates it when the job is runnable. A job that is not
/// runnable has its state staked as the pause's cause, so the goal reads as
/// waiting on the job rather than as an unattributed pause. `None` when the job
/// has no live session to apply it to.
pub(crate) fn apply_goal_intent(
    process_state: &AgentProcessState,
    run_id: &str,
    intent: GoalIntent,
    runnable: JobRunnable,
    job_pause: Option<JobPauseState>,
) -> Result<Option<GoalReactivationResult>, String> {
    match with_session_control(process_state, run_id, |stdin, claim| {
        if let Some(state) = job_pause {
            claim.stake(crate::agent_process::process::PauseIntent::Stake(
                GoalPause::JobState(state),
            ));
        }
        super::codex::reactivate_app_server_goal(stdin, claim, None, runnable, intent)
    }) {
        Err(error) if no_live_session(&error) => Ok(None),
        result => result.map(Some),
    }
}

/// Read a live session's goal status and pause claim, changing nothing. `None`
/// when there is no live session, it is not a Codex thread, or it has no goal.
pub(crate) fn inspect_goal(
    process_state: &AgentProcessState,
    run_id: &str,
) -> Result<Option<GoalObservation>, String> {
    match with_session_control(process_state, run_id, |stdin, claim| {
        super::codex::inspect_app_server_goal(stdin, claim)
    }) {
        Err(error) if no_live_session(&error) => Ok(None),
        result => result,
    }
}

pub(crate) fn reconcile_goal(
    process_state: &AgentProcessState,
    run_id: &str,
    reconciliation: GoalReconciliation,
    intent: GoalIntent,
) -> Result<(), String> {
    with_session_control(process_state, run_id, |stdin, claim| {
        super::codex::reconcile_app_server_goal(stdin, claim, reconciliation, intent)
    })
}

/// Send an interrupt to a running agent process, because of `cause`.
pub(crate) fn send_interrupt(
    process_state: &AgentProcessState,
    run_id: &str,
    intent: PauseIntent,
    cause: InterruptCause,
) -> Result<(), String> {
    with_session_control(process_state, run_id, |control, claim| {
        if super::codex::pause_goal_and_interrupt_app_server_turn(
            control,
            claim,
            intent,
            cause.clone(),
        )? {
            return Ok(());
        }
        control.interrupt(cause).map(drop)
    })
}

/// A process that is being destroyed needs no surviving goal pause claim. The
/// teardown's `exit_reason` is the interrupt's cause, so the abort it produces
/// is read as the teardown's and left to the teardown to settle.
pub(crate) fn send_interrupt_before_kill(
    process_state: &AgentProcessState,
    run_id: &str,
    exit_reason: &str,
) -> Result<(), String> {
    with_session_control(process_state, run_id, |control, _claim| {
        control
            .interrupt(InterruptCause::Teardown {
                exit_reason: exit_reason.to_string(),
            })
            .map(drop)
    })
}

/// Send a model change to a running agent process.
pub(crate) fn send_set_model(
    process_state: &AgentProcessState,
    run_id: &str,
    model: &str,
) -> Result<(), String> {
    with_session_control(process_state, run_id, |control, _claim| {
        control.set_model(model)
    })
}

/// Send a permission mode change to a running agent process.
pub(crate) fn send_set_permission_mode(
    process_state: &AgentProcessState,
    run_id: &str,
    mode: &str,
) -> Result<(), String> {
    with_session_control(process_state, run_id, |control, _claim| {
        control.set_permission_mode(mode)
    })
}
