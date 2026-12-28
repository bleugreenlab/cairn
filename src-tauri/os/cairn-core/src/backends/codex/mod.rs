#[doc(hidden)]
pub mod backend_impl;

#[doc(hidden)]
pub const THREAD_OWNERSHIP_HOLD_PREFIX: &str = "codex/thread ownership/";
#[doc(hidden)]
pub use backend_impl::Reattached;
pub(crate) use backend_impl::{
    codex_image_transport, discover_catalog_blocking, reattach_pooled_session, AttemptGate,
    POOL_KEY_DRIFT,
};
mod events;
#[doc(hidden)]
pub mod permissions;
#[doc(hidden)]
pub mod placement;
pub mod pool;
#[doc(hidden)]
pub mod retention;
pub mod runtime;
#[doc(hidden)]
pub mod thread_params;

pub(crate) use events::{
    emit_codex_run_turn_completed, store_usage_result_event, terminal_tool_called_for_run,
};

pub use cairn_models::codex::tokens::{codex_account_identity, CodexAccountIdentity};

pub(super) const CODEX_BACKEND_NAME: &str = "Codex";

#[doc(hidden)]
pub const NO_CODEX_CREDENTIAL: &str = "No ChatGPT account is configured. Sign in to a ChatGPT account, or add an OpenAI API key, in Settings → Providers.";

#[cfg(any(test, feature = "test-utils"))]
pub type ScriptedStdinFixture = (
    Box<dyn crate::agent_process::process::SessionControl>,
    std::sync::Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
    std::sync::Arc<std::sync::Mutex<Option<String>>>,
);

use cairn_models::wire::codex_app_server::goal;

use crate::agent_process::process::{GoalPause, GoalPauseClaim, GoalPauseOwner, PauseIntent};
use crate::execution::jobs::{GoalIntent, GoalReactivation, GoalReconciliation, JobRunnable};

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum GoalPauseCause {
    Paused(GoalPause),
    OperatorOff,
    Unattributed,
    Complete,
}

#[derive(Debug, PartialEq, Eq)]
pub struct GoalObservation {
    pub status: goal::GoalStatus,
    pub claim: Option<GoalPause>,
}

pub(crate) fn inspect_app_server_goal(
    stdin: &mut dyn crate::agent_process::process::SessionControl,
    claim: &GoalPauseClaim,
) -> Result<Option<GoalObservation>, String> {
    let Some(app_stdin) = stdin
        .as_any_mut()
        .downcast_mut::<cairn_models::session::codex::CodexControl>()
    else {
        return Ok(None);
    };
    Ok(app_stdin.get_goal()?.map(|goal| GoalObservation {
        status: goal.status,
        claim: claim.inspect(),
    }))
}

pub(crate) fn apply_goal_intent_at_launch(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
    native_goal: &cairn_models::interface::session::NativeGoal,
    control: &mut dyn crate::agent_process::process::SessionControl,
) -> Result<(), String> {
    if matches!(
        native_goal,
        cairn_models::interface::session::NativeGoal::Objective(_)
    ) && crate::execution::jobs::goal_intent_for_run(orch, run_id)? == GoalIntent::Off
    {
        pause_goal_before_first_turn(control)?;
    }
    Ok(())
}

fn pause_goal_before_first_turn(
    control: &mut dyn crate::agent_process::process::SessionControl,
) -> Result<(), String> {
    let Some(app_stdin) = control
        .as_any_mut()
        .downcast_mut::<cairn_models::session::codex::CodexControl>()
    else {
        return Ok(());
    };
    match app_stdin.get_goal()? {
        Some(goal)
            if !matches!(
                goal.status,
                goal::GoalStatus::Paused | goal::GoalStatus::Complete
            ) =>
        {
            request_goal_pause(app_stdin)?;
            Ok(())
        }
        _ => Ok(()),
    }
}

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum GoalReactivationResult {
    Lifted {
        kind: &'static str,
        id: Option<String>,
    },
    StillPaused {
        cause: GoalPauseCause,
    },
    Active,
    ActivationFailed,
}

#[doc(hidden)]
pub fn reactivate_app_server_goal(
    stdin: &mut dyn crate::agent_process::process::SessionControl,
    claim: &mut GoalPauseClaim,
    trigger: Option<&GoalReactivation>,
    runnable: JobRunnable,
    intent: GoalIntent,
) -> Result<GoalReactivationResult, String> {
    let Some(app_stdin) = stdin
        .as_any_mut()
        .downcast_mut::<cairn_models::session::codex::CodexControl>()
    else {
        return Ok(GoalReactivationResult::Active);
    };
    match plan_goal_reactivation(app_stdin, claim, trigger, runnable, intent)? {
        GoalReactivationPlan::Settled(result) => Ok(result),
        GoalReactivationPlan::Lift(authority) => apply_goal_lift(app_stdin, claim, authority),
    }
}

// WHY: Activating an idle goal can start its turn before the delivery claims its own.
#[doc(hidden)]
pub fn deliver_and_reactivate_app_server_goal(
    stdin: &mut dyn crate::agent_process::process::SessionControl,
    claim: &mut GoalPauseClaim,
    input: &cairn_models::interface::session::SessionInput<'_>,
    trigger: Option<&GoalReactivation>,
    runnable: JobRunnable,
    intent: GoalIntent,
) -> Result<GoalReactivationResult, super::stdin::InputDeliveryError> {
    use super::stdin::InputDeliveryError;

    let plan = match stdin
        .as_any_mut()
        .downcast_mut::<cairn_models::session::codex::CodexControl>()
    {
        Some(app_stdin) => plan_goal_reactivation(app_stdin, claim, trigger, runnable, intent)
            .map_err(InputDeliveryError::BeforeSend)?,
        None => GoalReactivationPlan::Settled(GoalReactivationResult::Active),
    };
    stdin.send(input).map_err(InputDeliveryError::Refused)?;
    let authority = match plan {
        GoalReactivationPlan::Settled(result) => return Ok(result),
        GoalReactivationPlan::Lift(authority) => authority,
    };
    let Some(app_stdin) = stdin
        .as_any_mut()
        .downcast_mut::<cairn_models::session::codex::CodexControl>()
    else {
        unreachable!("a lift is planned only for a Codex control");
    };
    Ok(
        apply_goal_lift(app_stdin, claim, authority).unwrap_or_else(|error| {
            tracing::warn!(
                %error,
                claim = ?claim.inspect(),
                "native goal activation failed after its message was delivered; the pause stays"
            );
            GoalReactivationResult::ActivationFailed
        }),
    )
}

enum GoalReactivationPlan<'a> {
    Settled(GoalReactivationResult),
    Lift(LiftAuthority<'a>),
}

enum LiftAuthority<'a> {
    Owned(&'a GoalPauseOwner),
    Unowned,
}

fn plan_goal_reactivation<'a>(
    app_stdin: &cairn_models::session::codex::CodexControl,
    claim: &mut GoalPauseClaim,
    trigger: Option<&'a GoalReactivation>,
    runnable: JobRunnable,
    intent: GoalIntent,
) -> Result<GoalReactivationPlan<'a>, String> {
    let settled = |result| Ok(GoalReactivationPlan::Settled(result));
    let Some(goal) = app_stdin.get_goal()? else {
        return settled(GoalReactivationResult::Active);
    };
    if goal.status == goal::GoalStatus::Complete {
        return settled(GoalReactivationResult::StillPaused {
            cause: GoalPauseCause::Complete,
        });
    }
    if intent == GoalIntent::Off {
        if let Some(GoalReactivation::OwnedConditionResolved(owner)) = trigger {
            claim.consume(owner);
        }
        if goal.status != goal::GoalStatus::Paused {
            request_goal_pause(app_stdin)?;
        }
        return settled(GoalReactivationResult::StillPaused {
            cause: GoalPauseCause::OperatorOff,
        });
    }
    if goal.status != goal::GoalStatus::Paused {
        return settled(GoalReactivationResult::Active);
    }
    match (claim.inspect(), trigger) {
        (Some(GoalPause::Owned(_)), Some(GoalReactivation::OwnedConditionResolved(owner))) => {
            Ok(GoalReactivationPlan::Lift(LiftAuthority::Owned(owner)))
        }
        (None | Some(GoalPause::JobState(_) | GoalPause::Interrupted), _)
            if runnable == JobRunnable::Attested =>
        {
            Ok(GoalReactivationPlan::Lift(LiftAuthority::Unowned))
        }
        _ => {
            let cause = refused_lift_cause(claim);
            tracing::debug!(?cause, "native goal pause release refused");
            settled(GoalReactivationResult::StillPaused { cause })
        }
    }
}

fn apply_goal_lift(
    app_stdin: &cairn_models::session::codex::CodexControl,
    claim: &mut GoalPauseClaim,
    authority: LiftAuthority<'_>,
) -> Result<GoalReactivationResult, String> {
    let activation = || set_goal_status(app_stdin, goal::GoalStatus::Active);
    let lifted = match authority {
        LiftAuthority::Owned(owner) => claim
            .release(owner, activation)?
            .then(|| (owner.kind(), Some(owner.id().to_string()))),
        LiftAuthority::Unowned => claim
            .release_unowned(activation)?
            .then_some(("job_runnable", None)),
    };
    Ok(match lifted {
        Some((kind, id)) => GoalReactivationResult::Lifted { kind, id },
        None => {
            let cause = refused_lift_cause(claim);
            tracing::debug!(?cause, "native goal pause release refused");
            GoalReactivationResult::StillPaused { cause }
        }
    })
}

fn refused_lift_cause(claim: &GoalPauseClaim) -> GoalPauseCause {
    claim
        .inspect()
        .map_or(GoalPauseCause::Unattributed, GoalPauseCause::Paused)
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn scripted_owned_goal_stdin_for_test(
    thread_id: &str,
    provider_turn_id: &str,
    replies: Vec<Result<serde_json::Value, String>>,
) -> ScriptedStdinFixture {
    let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let client = std::sync::Arc::new(
        cairn_models::codex::app_server::AppServerClient::for_test_scripted(
            replies,
            requests.clone(),
        ),
    );
    let current_turn_id =
        std::sync::Arc::new(std::sync::Mutex::new(Some(provider_turn_id.to_string())));
    let stdin = cairn_models::session::codex::CodexControl::new(
        client,
        thread_id.to_string(),
        "/tmp/project".to_string(),
        None,
        None,
        None,
        current_turn_id.clone(),
    );
    (Box::new(stdin), requests, current_turn_id)
}

#[cfg(any(test, feature = "test-utils"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FakeRefusal {
    Nothing,
    Pause,
    PauseAnswered(&'static str),
    PauseReplyLost,
    Activation,
    TurnStart,
    Interrupt,
}

#[cfg(any(test, feature = "test-utils"))]
pub fn fake_goal_control_for_test(
    goal: Option<&'static str>,
    refusal: FakeRefusal,
    delivered_turn: &'static str,
    provider_turn_id: &str,
) -> ScriptedStdinFixture {
    use serde_json::json;
    let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let status = std::sync::Mutex::new(goal.map(str::to_string));
    let goal_reply = |status: &Option<String>| match status {
        Some(status) => json!({"result": {"goal": {
            "threadId": "native-thread",
            "objective": "finish assigned issue",
            "status": status,
            "tokenBudget": null,
            "tokensUsed": 0,
            "timeUsedSeconds": 0,
            "createdAt": 1,
            "updatedAt": 2
        }}}),
        None => json!({"result": {"goal": null}}),
    };
    let client = std::sync::Arc::new(
        cairn_models::codex::app_server::AppServerClient::for_test_responding(
            move |request| match request["method"].as_str() {
                Some("thread/goal/get") => Ok(goal_reply(&status.lock().unwrap())),
                Some("thread/goal/set") => {
                    let next = request["params"]["status"].as_str();
                    if (refusal == FakeRefusal::Pause && next == Some("paused"))
                        || (refusal == FakeRefusal::Activation && next == Some("active"))
                    {
                        return Err(format!("scripted {refusal:?} refusal"));
                    }
                    let mut current = status.lock().unwrap();
                    match (refusal, next) {
                        (FakeRefusal::PauseAnswered(answer), Some("paused")) => {
                            *current = Some(answer.to_string());
                        }
                        (_, Some(next)) => *current = Some(next.to_string()),
                        (_, None) => {}
                    }
                    if refusal == FakeRefusal::PauseReplyLost && next == Some("paused") {
                        return Err("scripted lost pause reply".to_string());
                    }
                    Ok(goal_reply(&current))
                }
                Some("turn/interrupt") if refusal == FakeRefusal::Interrupt => {
                    Err("scripted turn/interrupt refusal".to_string())
                }
                Some("turn/start") if refusal == FakeRefusal::TurnStart => {
                    Err("scripted turn/start refusal".to_string())
                }
                Some("turn/start") => Ok(json!({"result": {"turn": {"id": delivered_turn}}})),
                _ => Ok(serde_json::Value::Null),
            },
            requests.clone(),
        ),
    );
    let current_turn_id =
        std::sync::Arc::new(std::sync::Mutex::new(Some(provider_turn_id.to_string())));
    let stdin = cairn_models::session::codex::CodexControl::new(
        client,
        "native-thread".to_string(),
        "/tmp/project".to_string(),
        None,
        None,
        None,
        current_turn_id.clone(),
    );
    (Box::new(stdin), requests, current_turn_id)
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn scripted_delegated_wait_stdin_for_test(
    thread_id: &str,
    provider_turn_id: &str,
) -> ScriptedStdinFixture {
    let goal = |status: &str| {
        serde_json::json!({
            "result": { "goal": {
                "threadId": thread_id,
                "objective": "finish assigned issue",
                "status": status,
                "tokenBudget": null,
                "tokensUsed": 0,
                "timeUsedSeconds": 0,
                "createdAt": 1,
                "updatedAt": 2
            }}
        })
    };
    let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let client = std::sync::Arc::new(
        cairn_models::codex::app_server::AppServerClient::for_test_scripted(
            vec![
                Ok(goal("active")),
                Ok(goal("paused")),
                Ok(goal("paused")),
                Ok(goal("paused")),
                Ok(serde_json::Value::Null),
                Ok(goal("paused")),
                Ok(serde_json::json!({
                    "result": { "turn": { "id": "provider-unblocked" } }
                })),
                Ok(goal("active")),
            ],
            requests.clone(),
        ),
    );
    let current_turn_id =
        std::sync::Arc::new(std::sync::Mutex::new(Some(provider_turn_id.to_string())));
    let stdin = cairn_models::session::codex::CodexControl::new(
        client,
        thread_id.to_string(),
        "/tmp/project".to_string(),
        None,
        None,
        None,
        current_turn_id.clone(),
    );
    (Box::new(stdin), requests, current_turn_id)
}

#[doc(hidden)]
pub fn pause_goal_and_interrupt_provider_turn(
    stdin: &mut dyn crate::agent_process::process::SessionControl,
    claim: &mut GoalPauseClaim,
    provider_turn_id: &str,
    intent: PauseIntent,
) -> Result<bool, String> {
    let Some(app_stdin) = stdin
        .as_any_mut()
        .downcast_mut::<cairn_models::session::codex::CodexControl>()
    else {
        return Ok(false);
    };
    pause_goal(app_stdin, claim, intent)?;
    app_stdin.interrupt_untracked_turn(
        provider_turn_id,
        cairn_models::interface::session::InterruptCause::GoalDeferral,
    )?;
    Ok(true)
}

// WHY: An interrupted turn can immediately continue its goal; serialize the pause before the interrupt.
#[doc(hidden)]
pub fn pause_goal_and_interrupt_app_server_turn(
    stdin: &mut dyn crate::agent_process::process::SessionControl,
    claim: &mut GoalPauseClaim,
    intent: PauseIntent,
    cause: cairn_models::interface::session::InterruptCause,
) -> Result<bool, String> {
    let Some(app_stdin) = stdin
        .as_any_mut()
        .downcast_mut::<cairn_models::session::codex::CodexControl>()
    else {
        return Ok(false);
    };
    pause_goal(app_stdin, claim, intent)?;
    app_stdin.interrupt(cause)?;
    Ok(true)
}

#[doc(hidden)]
pub fn set_app_server_goal_objective(
    stdin: &mut dyn crate::agent_process::process::SessionControl,
    objective: &str,
) -> Result<bool, String> {
    let Some(app_stdin) = stdin
        .as_any_mut()
        .downcast_mut::<cairn_models::session::codex::CodexControl>()
    else {
        return Ok(false);
    };
    let current = app_stdin.get_goal()?;
    if current
        .as_ref()
        .is_some_and(|goal| goal.objective == objective)
    {
        return Ok(false);
    }

    let status = current.as_ref().map(|goal| goal.status);
    let updated = app_stdin.set_goal(Some(objective), None, None)?;
    if updated.objective != objective || status.is_some_and(|status| updated.status != status) {
        return Err("Codex goal objective refresh returned unexpected state".to_string());
    }
    Ok(true)
}

pub(crate) fn app_server_serves_turn(
    stdin: &mut dyn crate::agent_process::process::SessionControl,
    provider_turn_id: &str,
) -> Result<Option<bool>, String> {
    let Some(app_stdin) = stdin
        .as_any_mut()
        .downcast_mut::<cairn_models::session::codex::CodexControl>()
    else {
        return Ok(None);
    };
    app_stdin.serves_turn(provider_turn_id).map(Some)
}

// WHY: Codex rejects objective-less status updates when no goal exists.
#[doc(hidden)]
pub fn reconcile_app_server_goal(
    stdin: &mut dyn crate::agent_process::process::SessionControl,
    claim: &mut GoalPauseClaim,
    reconciliation: GoalReconciliation,
    intent: GoalIntent,
) -> Result<(), String> {
    if reconciliation == GoalReconciliation::Active {
        return reactivate_app_server_goal(stdin, claim, None, JobRunnable::Attested, intent)
            .map(|_| ());
    }
    let Some(app_stdin) = stdin
        .as_any_mut()
        .downcast_mut::<cairn_models::session::codex::CodexControl>()
    else {
        return Ok(());
    };
    match reconciliation {
        GoalReconciliation::Active => unreachable!("active reconciliation handled before downcast"),
        GoalReconciliation::Paused(state) => pause_goal(
            app_stdin,
            claim,
            PauseIntent::Stake(GoalPause::JobState(state)),
        ),
        GoalReconciliation::Blocked => {
            restore_nonterminal_goal_status(app_stdin, goal::GoalStatus::Blocked)
        }
        GoalReconciliation::Complete => set_goal_status(app_stdin, goal::GoalStatus::Complete),
    }
}

#[doc(hidden)]
pub struct DurableGoalPause {
    previous_status: Option<goal::GoalStatus>,
    previous_claim: Option<GoalPause>,
    staked_claim: Option<GoalPause>,
}

fn pause_goal(
    app_stdin: &cairn_models::session::codex::CodexControl,
    claim: &mut GoalPauseClaim,
    intent: PauseIntent,
) -> Result<(), String> {
    let Some(goal) = app_stdin.get_goal()? else {
        return Ok(());
    };
    if goal.status == goal::GoalStatus::Complete {
        return Ok(());
    }
    if request_goal_pause(app_stdin)? == Some(goal::GoalStatus::Paused) {
        claim.stake(intent);
    }
    Ok(())
}

pub(crate) fn pause_app_server_goal_for_handoff(
    stdin: &mut dyn crate::agent_process::process::SessionControl,
    claim: &mut GoalPauseClaim,
) -> Result<bool, String> {
    let Some(app_stdin) = stdin
        .as_any_mut()
        .downcast_mut::<cairn_models::session::codex::CodexControl>()
    else {
        return Ok(false);
    };
    pause_goal(app_stdin, claim, PauseIntent::Stake(GoalPause::Interrupted))?;
    Ok(true)
}

#[doc(hidden)]
pub fn pause_app_server_goal_for_durable_wait(
    stdin: &mut dyn crate::agent_process::process::SessionControl,
    claim: &mut GoalPauseClaim,
    intent: PauseIntent,
) -> Result<Option<DurableGoalPause>, String> {
    let Some(app_stdin) = stdin
        .as_any_mut()
        .downcast_mut::<cairn_models::session::codex::CodexControl>()
    else {
        return Ok(None);
    };
    let previous_status = app_stdin.get_goal()?.map(|goal| goal.status);
    let previous_claim = claim.inspect();
    let mut current_status = previous_status;
    if let Some(status) = previous_status.filter(|status| {
        !matches!(
            status,
            goal::GoalStatus::Paused | goal::GoalStatus::Complete
        )
    }) {
        current_status = match request_goal_pause(app_stdin) {
            Ok(current) => current,
            Err(RefusedGoalPause {
                error,
                may_still_land,
            }) => {
                if let Err(rollback_error) = undo_goal_pause(app_stdin, status, may_still_land) {
                    claim.stake(PauseIntent::Stake(GoalPause::Interrupted));
                    return Err(format!(
                        "{error}; native goal rollback also failed: {rollback_error}"
                    ));
                }
                return Err(error);
            }
        };
    }
    if current_status == Some(goal::GoalStatus::Paused) {
        claim.stake(intent);
    }
    Ok(Some(DurableGoalPause {
        previous_status,
        previous_claim,
        staked_claim: claim.inspect(),
    }))
}

#[doc(hidden)]
pub fn restore_app_server_goal_after_failed_durable_wait(
    stdin: &mut dyn crate::agent_process::process::SessionControl,
    claim: &mut GoalPauseClaim,
    pause: Option<DurableGoalPause>,
) -> Result<(), String> {
    let Some(pause) = pause else {
        return Ok(());
    };
    if claim.inspect() != pause.staked_claim {
        return Ok(());
    }
    let Some(app_stdin) = stdin
        .as_any_mut()
        .downcast_mut::<cairn_models::session::codex::CodexControl>()
    else {
        return Err("Codex app-server stdin unavailable during durable-wait rollback".to_string());
    };
    if let Some(status) = pause.previous_status.filter(|status| {
        !matches!(
            status,
            goal::GoalStatus::Paused | goal::GoalStatus::Complete
        )
    }) {
        undo_goal_pause(app_stdin, status, false)?;
    }
    claim.rollback(&pause.staked_claim, pause.previous_claim);
    Ok(())
}

fn restore_nonterminal_goal_status(
    app_stdin: &cairn_models::session::codex::CodexControl,
    status: goal::GoalStatus,
) -> Result<(), String> {
    if app_stdin
        .get_goal()?
        .is_none_or(|goal| goal.status == goal::GoalStatus::Complete)
    {
        return Ok(());
    }
    set_goal_status(app_stdin, status)
}

struct RefusedGoalPause {
    error: String,
    may_still_land: bool,
}

impl From<RefusedGoalPause> for String {
    fn from(refused: RefusedGoalPause) -> Self {
        refused.error
    }
}

// WHY: A pause whose reply was lost can land after this read, so a goal that still reads active is
// written too: the later write undoes it.
fn undo_goal_pause(
    app_stdin: &cairn_models::session::codex::CodexControl,
    previous: goal::GoalStatus,
    may_still_land: bool,
) -> Result<(), String> {
    if app_stdin.get_goal()?.is_some_and(|goal| {
        goal.status == goal::GoalStatus::Paused
            || (may_still_land && goal.status == goal::GoalStatus::Active)
    }) {
        set_goal_status(app_stdin, previous)?;
    }
    Ok(())
}

// WHY: Codex answers with the row it re-reads after the write, which can hold a status the goal
// reached by itself meanwhile, and it keeps `budgetLimited` when asked to pause. It continues only
// an active goal, so every other status satisfies the request.
fn request_goal_pause(
    app_stdin: &cairn_models::session::codex::CodexControl,
) -> Result<Option<goal::GoalStatus>, RefusedGoalPause> {
    let current = match app_stdin.set_goal(None, Some(goal::GoalStatus::Paused), None) {
        Ok(updated) => Some(updated.status),
        Err(error) => match app_stdin.get_goal() {
            Ok(goal)
                if goal
                    .as_ref()
                    .is_none_or(|goal| goal.status != goal::GoalStatus::Active) =>
            {
                goal.map(|goal| goal.status)
            }
            _ => {
                return Err(RefusedGoalPause {
                    error,
                    may_still_land: true,
                })
            }
        },
    };
    if current == Some(goal::GoalStatus::Active) {
        return Err(RefusedGoalPause {
            error: "Codex goal pause was not acknowledged: the goal is still active".to_string(),
            may_still_land: false,
        });
    }
    Ok(current)
}

fn set_goal_status(
    app_stdin: &cairn_models::session::codex::CodexControl,
    status: goal::GoalStatus,
) -> Result<(), String> {
    match app_stdin.set_goal(None, Some(status), None) {
        Ok(updated) if updated.status == status => Ok(()),
        Ok(updated) => Err(format!(
            "Codex goal status update was not acknowledged: requested {status:?}, received {:?}",
            updated.status
        )),
        Err(error) => match app_stdin.get_goal() {
            Ok(None) => Ok(()),
            _ => Err(error),
        },
    }
}

pub struct CodexBackend;

pub(crate) fn cairn_codex_home() -> std::path::PathBuf {
    cairn_common::paths::cairn_home().join("codex")
}
