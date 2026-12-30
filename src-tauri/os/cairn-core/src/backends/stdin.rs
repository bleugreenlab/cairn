use crate::agent_process::process::{
    AgentProcessState, GoalPauseClaim, PauseIntent, SessionControl,
};
use cairn_models::interface::session::{
    ExactTurn, ExactTurnInterrupt, ExactTurnInterruptError, InputAuthor, InputError,
    InterruptCause, SessionInput,
};

fn with_session_control<T, F>(
    process_state: &AgentProcessState,
    run_id: &str,
    f: F,
) -> Result<T, String>
where
    F: FnOnce(&mut dyn SessionControl, &mut GoalPauseClaim) -> Result<T, String>,
{
    // WHY: Provider I/O must not hold the process registry lock.
    let control = {
        let processes = process_state.processes.lock().map_err(|e| e.to_string())?;
        processes
            .get(run_id)
            .ok_or_else(|| format!("Process not found: {run_id}"))?
            .goal_control()
    };
    control.with_control(f)
}

#[doc(hidden)]
pub fn prepare_rewind(
    process_state: &AgentProcessState,
    run_id: &str,
    rewind: &cairn_models::interface::rewind::NativeRewind,
) -> Result<String, String> {
    with_session_control(process_state, run_id, |control, _claim| {
        control.prepare_rewind(rewind)
    })
}

pub use super::codex::GoalObservation;
#[doc(hidden)]
pub use super::codex::{GoalPauseCause, GoalReactivationResult};
use crate::agent_process::process::{GoalPause, JobPauseState};
use crate::execution::jobs::{GoalIntent, GoalReactivation, GoalReconciliation, JobRunnable};

fn no_live_session(error: &str) -> bool {
    error.starts_with("Process not found:")
        || error == crate::agent_process::process::NO_SESSION_CONTROL
}

pub(crate) fn pause_goal_for_durable_wait(
    process_state: &AgentProcessState,
    run_id: &str,
    intent: PauseIntent,
) -> Result<Option<super::codex::DurableGoalPause>, String> {
    match with_session_control(process_state, run_id, |stdin, claim| {
        super::codex::pause_app_server_goal_for_durable_wait(stdin, claim, intent)
    }) {
        Err(error) if no_live_session(&error) => Ok(None),
        result => result,
    }
}

// WHY: Codex can continue an active goal as soon as it receives the tool result; waiting to pause at the interrupt would race it.
pub fn arm_terminal_handoff(process_state: &AgentProcessState, run_id: &str) -> bool {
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
    if pause.is_none() {
        return Ok(());
    }
    with_session_control(process_state, run_id, |stdin, claim| {
        super::codex::restore_app_server_goal_after_failed_durable_wait(stdin, claim, pause)
    })
}

#[doc(hidden)]
pub fn defer_codex_goal_turn(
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

pub(crate) fn codex_turns_in_progress(
    process_state: &AgentProcessState,
    run_id: &str,
    deadline: std::time::Instant,
) -> Result<Vec<String>, String> {
    with_codex(process_state, run_id, |codex| {
        codex.turns_in_progress(deadline)
    })?
    .ok_or_else(|| "the session is not served by a Codex app-server".to_string())
}

pub(crate) fn codex_silent_for(
    process_state: &AgentProcessState,
    run_id: &str,
) -> Option<std::time::Duration> {
    with_codex(process_state, run_id, |codex| Ok(codex.silent_for()))
        .ok()
        .flatten()
        .flatten()
}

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

#[derive(Debug, thiserror::Error)]
pub enum InputDeliveryError {
    #[error("{0}")]
    BeforeSend(String),
    #[error("{0}")]
    Refused(String),
    #[error("{0}")]
    Unconfirmed(String),
}

impl From<InputError> for InputDeliveryError {
    fn from(error: InputError) -> Self {
        match error {
            InputError::NotAccepted(reason) => Self::Refused(reason),
            InputError::Unconfirmed(reason) => Self::Unconfirmed(reason),
        }
    }
}

impl From<InputDeliveryError> for String {
    fn from(error: InputDeliveryError) -> Self {
        match error {
            InputDeliveryError::BeforeSend(reason)
            | InputDeliveryError::Refused(reason)
            | InputDeliveryError::Unconfirmed(reason) => reason,
        }
    }
}

// WHY: a prompt the provider may still start would race anything sent after it, and a turn that
// announces itself does not say which prompt it answers, so only a new process lifts this.
fn deliver<T>(
    process_state: &AgentProcessState,
    run_id: &str,
    send: impl FnOnce(&mut dyn SessionControl, &mut GoalPauseClaim) -> Result<T, InputDeliveryError>,
) -> Result<T, InputDeliveryError> {
    if process_state.input_unconfirmed(run_id) {
        return Err(InputDeliveryError::BeforeSend(format!(
            "run {run_id} takes no more input: its provider never confirmed the last prompt"
        )));
    }
    let delivered = with_session_control(process_state, run_id, |control, claim| {
        Ok(send(control, claim))
    })
    .map_err(InputDeliveryError::BeforeSend)?;
    if matches!(delivered, Err(InputDeliveryError::Unconfirmed(_))) {
        process_state.mark_input_unconfirmed(run_id);
    }
    if delivered.is_err() && connection_failed(process_state, run_id) {
        if let Some(attachment) = process_state.pooled_attachment(run_id) {
            let _ = attachment.server().check_health();
        }
        // WHY: nothing was written, and recovery gives this session a new connection to retry on.
        if let Err(InputDeliveryError::Refused(reason)) = delivered {
            return Err(InputDeliveryError::BeforeSend(reason));
        }
    }
    delivered
}

pub(crate) fn connection_failed(process_state: &AgentProcessState, run_id: &str) -> bool {
    with_codex(process_state, run_id, |codex| Ok(codex.connection_failed()))
        .is_ok_and(|failed| failed == Some(true))
}

fn with_codex<T>(
    process_state: &AgentProcessState,
    run_id: &str,
    ask: impl FnOnce(&cairn_models::session::codex::CodexControl) -> Result<T, String>,
) -> Result<Option<T>, String> {
    with_session_control(process_state, run_id, |control, _claim| {
        control
            .as_any_mut()
            .downcast_mut::<cairn_models::session::codex::CodexControl>()
            .map(|codex| ask(codex))
            .transpose()
    })
}

fn with_agy<T>(
    process_state: &AgentProcessState,
    run_id: &str,
    ask: impl FnOnce(&cairn_models::session::agy::AgyControl) -> T,
) -> Option<T> {
    with_session_control(process_state, run_id, |control, _claim| {
        Ok(control
            .as_any_mut()
            .downcast_mut::<cairn_models::session::agy::AgyControl>()
            .map(|agy| ask(agy)))
    })
    .ok()
    .flatten()
}

pub(crate) fn last_agy_prompt(process_state: &AgentProcessState, run_id: &str) -> Option<u64> {
    with_agy(process_state, run_id, |agy| agy.last_prompt_id()).flatten()
}

const PRIOR_PROMPT_POLL: std::time::Duration = std::time::Duration::from_millis(10);

pub(crate) struct PriorAgyPrompt {
    run_id: String,
    prompt_id: u64,
    stops_before: u64,
    timed_out: bool,
}

impl PriorAgyPrompt {
    pub(crate) fn of(process_state: &AgentProcessState, run_id: &str) -> Option<Self> {
        if process_state.input_unconfirmed(run_id) {
            return None;
        }
        let prompt_id = with_agy(process_state, run_id, |agy| {
            agy.stopped_or_answered_prompt()
        })
        .flatten()?;
        Some(Self {
            run_id: run_id.to_string(),
            prompt_id,
            stops_before: process_state.stops_requested(run_id),
            timed_out: false,
        })
    }

    pub(crate) fn run_id(&self) -> &str {
        &self.run_id
    }

    pub(crate) fn wait(&mut self, process_state: &AgentProcessState) {
        let deadline = std::time::Instant::now() + cairn_models::session::agy::CANCEL_SETTLE_WAIT;
        while process_state.owes_prompt_output(&self.run_id, self.prompt_id) {
            if std::time::Instant::now() >= deadline {
                self.timed_out = true;
                return;
            }
            std::thread::sleep(PRIOR_PROMPT_POLL);
        }
    }

    pub(crate) fn stopped_since(&self, process_state: &AgentProcessState) -> bool {
        process_state.stops_requested(&self.run_id) != self.stops_before
    }

    // WHY: agy's answer is not enough: rows queued before it may still wait for the reader, and a
    // turn attached now would take them.
    pub(crate) fn expired(&self, process_state: &AgentProcessState) -> bool {
        self.timed_out && process_state.owes_prompt_output(&self.run_id, self.prompt_id)
    }
}

pub(crate) fn serves_a_turn(
    process_state: &AgentProcessState,
    run_id: &str,
    deadline: std::time::Instant,
) -> Result<bool, String> {
    with_codex(process_state, run_id, |codex| {
        codex.turns_in_progress(deadline)
    })
    .map(|turns| turns.is_some_and(|turns| !turns.is_empty()))
}

pub fn send_user_message(
    process_state: &AgentProcessState,
    run_id: &str,
    content: &crate::agent_process::stdin::MessageContent,
    session_id: &str,
    parent_tool_use_id: Option<&str>,
    author: InputAuthor,
) -> Result<(), InputDeliveryError> {
    deliver(process_state, run_id, |control, _claim| {
        control
            .send(&SessionInput {
                content,
                session_id,
                parent_tool_use_id,
                author,
            })
            .map_err(InputDeliveryError::from)
    })
}

// WHY: Hold the same claim across delivery and lift so a stop cannot stake its own claim between them.
#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn send_user_message_reactivating_goal(
    process_state: &AgentProcessState,
    run_id: &str,
    content: &crate::agent_process::stdin::MessageContent,
    session_id: &str,
    author: InputAuthor,
    trigger: Option<&GoalReactivation>,
    runnable: JobRunnable,
    intent: GoalIntent,
) -> Result<GoalReactivationResult, InputDeliveryError> {
    deliver(process_state, run_id, |control, claim| {
        super::codex::deliver_and_reactivate_app_server_goal(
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
        )
    })
}

// WHY: Read under launch authority so the receipt still names the delivery just made.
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

#[doc(hidden)]
pub fn reactivate_goal(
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

pub fn inspect_goal(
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

#[doc(hidden)]
pub fn send_interrupt(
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

pub(crate) fn send_set_model(
    process_state: &AgentProcessState,
    run_id: &str,
    model: &str,
) -> Result<(), String> {
    with_session_control(process_state, run_id, |control, _claim| {
        control.set_model(model)
    })
}

pub(crate) fn send_set_permission_mode(
    process_state: &AgentProcessState,
    run_id: &str,
    mode: &str,
) -> Result<(), String> {
    with_session_control(process_state, run_id, |control, _claim| {
        control.set_permission_mode(mode)
    })
}
