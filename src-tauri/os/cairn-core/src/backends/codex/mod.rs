//! Codex CLI backend implementation.
//!
//! Communicates with `codex app-server` over stdio using JSON-RPC.
//! Cairn starts or resumes a Codex thread, starts turns against that thread,
//! and translates app-server notifications into Cairn transcript events.

mod backend_impl;
pub(crate) use backend_impl::{
    codex_image_transport, discover_catalog_blocking, reattach_pooled_session, AttemptGate,
    Reattached,
};
mod events;
mod permissions;
pub(crate) mod placement;
pub mod pool;
pub(crate) mod retention;
pub mod runtime;
mod thread_params;

pub(crate) use events::{
    emit_codex_run_turn_completed, store_usage_result_event, terminal_tool_called_for_run,
};

pub use cairn_models::codex::tokens::{codex_account_identity, CodexAccountIdentity};

pub(super) const CODEX_BACKEND_NAME: &str = "Codex";

/// Refusal shown only when no Codex credential is configured.
pub(crate) const NO_CODEX_CREDENTIAL: &str = "No ChatGPT account is configured. Sign in to a ChatGPT account, or add an OpenAI API key, in Settings → Providers.";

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
pub(crate) enum GoalPauseCause {
    Paused(GoalPause),
    /// The operator turned the job's goal off.
    OperatorOff,
    /// The provider reports Paused and Cairn holds no typed claim.
    Unattributed,
    Complete,
}

/// What a live Codex thread's goal looks like right now: the provider's status
/// and Cairn's claim on why it is paused.
#[derive(Debug, PartialEq, Eq)]
pub struct GoalObservation {
    pub status: goal::GoalStatus,
    pub claim: Option<GoalPause>,
}

/// Read a live thread's goal and claim without changing either. `None` when the
/// session is not a Codex app-server thread or its thread carries no goal.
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

/// The operator's goal intent outlives every process: a job whose goal is
/// turned off opens its thread paused, before its first turn can end and let
/// Codex continue on its own.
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

/// Pause a freshly opened thread's goal before its first turn starts. The pause
/// needs no claim: the durable intent is what keeps every release path from
/// lifting it.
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
            set_goal_status(app_stdin, goal::GoalStatus::Paused)
        }
        _ => Ok(()),
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum GoalReactivationResult {
    Lifted {
        kind: &'static str,
        id: Option<String>,
    },
    StillPaused {
        cause: GoalPauseCause,
    },
    Active,
    /// The lift was authorized but Codex did not apply the activation after
    /// the message was delivered. Not a refusal: the claim stays for the next
    /// delivery to lift.
    ActivationFailed,
}

/// The provider owns status; Cairn owns the authorization to lift a pause, and
/// the operator's durable intent decides whether any lift is allowed at all.
/// Callers hold stdin and the process-scoped claim throughout this operation.
///
/// A delivered message never changes the intent, so with the goal turned off
/// this keeps (or makes) the goal paused whatever arrived: the message still
/// runs its own turn, and the goal just does not continue past it.
pub(crate) fn reactivate_app_server_goal(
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

/// Deliver `input` and, when the pause may be lifted, activate the goal only
/// after the delivered message's turn has started, all under one hold of the
/// control and claim.
///
/// Codex starts a goal turn as soon as a goal is set active on an idle thread,
/// and answers `thread/goal/set` before that start. Activating first therefore
/// races the delivery's `turn/start`: when the goal turn wins, the message is
/// steered into it instead of opening its own turn. Activated while the
/// delivered turn runs, the goal continues only when that turn ends
/// (`a_goal_set_active_mid_turn_starts_no_second_turn` in the Codex contract).
///
/// A failed send activates nothing and leaves the claim as it was. A failed
/// activation after a successful send is not an error, because the message is
/// delivered: it answers [`GoalReactivationResult::ActivationFailed`], and the
/// pause stays, its claim intact, for the next delivery to lift.
pub(crate) fn deliver_and_reactivate_app_server_goal(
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

/// What a reactivation decided before any activation is sent.
enum GoalReactivationPlan<'a> {
    /// Nothing to activate: the goal is absent, active, complete, or stays paused.
    Settled(GoalReactivationResult),
    /// The pause may be lifted on this authority.
    Lift(LiftAuthority<'a>),
}

enum LiftAuthority<'a> {
    /// The durable condition that owns the pause resolved.
    Owned(&'a GoalPauseOwner),
    /// The job is attested runnable and the pause has no sticky owner.
    Unowned,
}

/// Decide whether the paused goal may be lifted. Everything short of the
/// activation happens here, pausing included: a pause never starts a turn, so
/// it is safe before a delivery.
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
            set_goal_status(app_stdin, goal::GoalStatus::Paused)?;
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

/// Activate the goal and spend the claim that authorized it. The claim clears
/// only once the provider acknowledges the activation.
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
pub(crate) fn scripted_owned_goal_stdin_for_test(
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

/// The one request a [`fake_goal_control_for_test`] provider refuses.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FakeRefusal {
    Nothing,
    /// A `thread/goal/set` to `paused`.
    Pause,
    /// A `thread/goal/set` to `active`.
    Activation,
    TurnStart,
}

/// A Codex control over a provider whose goal starts as `goal` (`None`: the
/// thread has no goal) and takes every status it is set to, refusing only the
/// request `refusal` names. A `turn/start` answers with `delivered_turn`.
/// Every request is recorded.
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
                    if let Some(next) = next {
                        *current = Some(next.to_string());
                    }
                    Ok(goal_reply(&current))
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

#[cfg(test)]
pub(crate) fn scripted_durable_wait_stdin_for_test(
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
                Ok(goal("active")),
                Ok(serde_json::json!({
                    "result": { "turn": { "id": "provider-wait-resolved" } }
                })),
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

#[cfg(test)]
pub(crate) fn scripted_durable_wait_rollback_stdin_for_test(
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

#[cfg(any(test, feature = "test-utils"))]
pub(crate) fn scripted_delegated_wait_stdin_for_test(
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

pub(crate) fn pause_goal_and_interrupt_provider_turn(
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

#[cfg(test)]
pub(crate) fn scripted_user_stop_stdin_for_test(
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
                Ok(serde_json::Value::Null),
                Ok(goal("paused")),
                Ok(serde_json::json!({
                    "result": { "turn": { "id": "provider-resumed" } }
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

/// Pause a native goal and interrupt its live turn as one stdin-serialized action.
///
/// Codex evaluates goal continuation when the interrupted turn becomes idle. The
/// goal therefore has to become non-continuing before `turn/interrupt` is sent;
/// issuing the two requests through separate stdin acquisitions leaves room for
/// another admitted message to reactivate the goal between them.
pub(crate) fn pause_goal_and_interrupt_app_server_turn(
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

pub(crate) fn set_app_server_goal_objective(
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

#[cfg(test)]
pub(crate) fn scripted_active_stdin_for_test(
    thread_id: &str,
    provider_turn_id: &str,
) -> ScriptedStdinFixture {
    let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let client = std::sync::Arc::new(
        cairn_models::codex::app_server::AppServerClient::for_test_scripted(
            vec![
                Ok(serde_json::json!({
                    "result": {
                        "goal": {
                            "threadId": thread_id,
                            "objective": "finish work",
                            "status": "active",
                            "tokenBudget": null,
                            "tokensUsed": 0,
                            "timeUsedSeconds": 0,
                            "createdAt": 1,
                            "updatedAt": 2
                        }
                    }
                })),
                Ok(serde_json::Value::Null),
                Ok(serde_json::json!({
                    "result": {
                        "goal": {
                            "threadId": thread_id,
                            "objective": "finish work",
                            "status": "active",
                            "tokenBudget": null,
                            "tokensUsed": 0,
                            "timeUsedSeconds": 0,
                            "createdAt": 1,
                            "updatedAt": 2
                        }
                    }
                })),
                Ok(serde_json::json!({
                    "result": {
                        "goal": {
                            "threadId": thread_id,
                            "objective": "finish work",
                            "status": "active",
                            "tokenBudget": null,
                            "tokensUsed": 0,
                            "timeUsedSeconds": 0,
                            "createdAt": 1,
                            "updatedAt": 2
                        }
                    }
                })),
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

/// Whether a Codex app-server thread is still serving `provider_turn_id`;
/// `None` for a control that is not a Codex app-server's and so cannot say.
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

/// Reconcile the thread's goal with its authoritative job state, if it has a goal.
///
/// An objective-less `thread/goal/set` is an *update*: the app-server rejects
/// it outright when the thread carries no goal. Goal-lessness is a supported
/// state, not a fault -- a standing project thread has its goal cleared on
/// purpose, and an ephemeral call never gets one -- so a thread without a goal
/// is simply nothing to steer. Reporting an error here would take the caller
/// down with it: message delivery, durable-wait suspension, turn-end
/// reconciliation, and watchdog recovery all gate on this result.
pub(crate) fn reconcile_app_server_goal(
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

/// The provider state changed while Cairn establishes a durable suspension.
///
/// The prior status is intentionally opaque outside this backend. In particular,
/// rollback must restore blocked, limited, or already-paused goals exactly
/// rather than assuming every live call began with an active goal.
pub(crate) struct DurableGoalPause {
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
    set_goal_status(app_stdin, goal::GoalStatus::Paused)?;
    claim.stake(intent);
    Ok(())
}

/// Pause a native goal because the turn ends at its next tool boundary. The
/// pause lands while the turn still runs, so the provider's own turn end finds
/// nothing to continue; the boundary's interrupt is what ends the turn.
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

pub(crate) fn pause_app_server_goal_for_durable_wait(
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
    // Snapshot absence honestly: rollback restores an unattributed pause, whose
    // recovery requires job admission, rather than inventing a sticky hold.
    let previous_claim = claim.inspect();
    if let Some(status) = previous_status.filter(|status| {
        !matches!(
            status,
            goal::GoalStatus::Paused | goal::GoalStatus::Complete
        )
    }) {
        if let Err(error) = set_goal_status(app_stdin, goal::GoalStatus::Paused) {
            if let Err(rollback_error) = restore_nonterminal_goal_status(app_stdin, status) {
                // An uncertain provider write must not leave a wait claim that
                // nothing will ever resolve; only the job's next admission lifts this.
                claim.stake(PauseIntent::Stake(GoalPause::Interrupted));
                return Err(format!(
                    "{error}; native goal rollback also failed: {rollback_error}"
                ));
            }
            return Err(error);
        }
    }
    if previous_status.is_some_and(|status| status != goal::GoalStatus::Complete) {
        claim.stake(intent);
    }
    Ok(Some(DurableGoalPause {
        previous_status,
        previous_claim,
        staked_claim: claim.inspect(),
    }))
}

pub(crate) fn restore_app_server_goal_after_failed_durable_wait(
    stdin: &mut dyn crate::agent_process::process::SessionControl,
    claim: &mut GoalPauseClaim,
    pause: Option<DurableGoalPause>,
) -> Result<(), String> {
    let Some(pause) = pause else {
        return Ok(());
    };
    // A later Stop or park owns both state and rollback now.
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
        if app_stdin
            .get_goal()?
            .is_none_or(|goal| goal.status == goal::GoalStatus::Complete)
        {
            return Ok(());
        }
        set_goal_status(app_stdin, status)?;
    }
    claim.rollback(&pause.staked_claim, pause.previous_claim);
    Ok(())
}

/// Failed writes and bookkeeping must not overwrite completion observed meanwhile.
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
        // Ask the thread itself rather than matching the rejection text: a
        // goal that is genuinely absent is a no-op, anything else is real.
        Err(error) => match app_stdin.get_goal() {
            Ok(None) => Ok(()),
            _ => Err(error),
        },
    }
}

/// Deliver a warm message the way message delivery does: through the
/// session's control.
#[cfg(test)]
fn send_app_server_user_message(
    control: &mut dyn crate::agent_process::process::SessionControl,
    content: &str,
) -> Result<(), String> {
    control.send(&cairn_models::interface::session::SessionInput {
        content: &crate::agent_process::stdin::MessageContent::text(content),
        session_id: "session-1",
        parent_tool_use_id: None,
        author: cairn_models::interface::session::InputAuthor::Operator,
    })
}

pub struct CodexBackend;

#[cfg(test)]
mod goal_objective_tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    fn goal(objective: &str, status: &str) -> serde_json::Value {
        serde_json::json!({
            "threadId": "thread-1", "objective": objective, "status": status,
            "tokenBudget": 500, "tokensUsed": 7, "timeUsedSeconds": 8,
            "createdAt": 1, "updatedAt": 2
        })
    }

    #[test]
    fn todo_refresh_preserves_paused_and_blocked_status_and_budget() {
        for status in ["paused", "blocked"] {
            let requests = Arc::new(Mutex::new(Vec::new()));
            let client = Arc::new(
                cairn_models::codex::app_server::AppServerClient::for_test_scripted(
                    vec![
                        Ok(serde_json::json!({"result": {"goal": goal("old", status)}})),
                        Ok(serde_json::json!({"result": {"goal": goal("new", status)}})),
                    ],
                    Arc::clone(&requests),
                ),
            );
            let mut stdin = cairn_models::session::codex::CodexControl::new(
                client,
                "thread-1".to_string(),
                "/tmp/project".to_string(),
                None,
                None,
                None,
                Arc::new(Mutex::new(None)),
            );

            assert!(set_app_server_goal_objective(&mut stdin, "new").unwrap());

            let requests = requests.lock().unwrap();
            assert_eq!(requests[1]["params"]["objective"], "new");
            assert!(requests[1]["params"].get("status").is_none());
            assert!(requests[1]["params"].get("tokenBudget").is_none());
        }
    }
}

#[cfg(test)]
mod goal_status_tests {
    use super::*;

    fn scripted_stdin(
        responses: Vec<serde_json::Value>,
    ) -> (
        Box<dyn crate::agent_process::process::SessionControl>,
        std::sync::Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
    ) {
        let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let client = std::sync::Arc::new(
            cairn_models::codex::app_server::AppServerClient::for_test_scripted(
                responses.into_iter().map(Ok).collect(),
                requests.clone(),
            ),
        );
        let stdin = cairn_models::session::codex::CodexControl::new(
            client,
            "thread-1".to_string(),
            "/tmp/project".to_string(),
            None,
            None,
            None,
            std::sync::Arc::new(std::sync::Mutex::new(None)),
        );
        (Box::new(stdin), requests)
    }

    /// A standing project thread has its goal cleared on purpose. Both queued
    /// user messages and review/attention pushes resume through the same warm
    /// message boundary, so neither may stop after the rejected status steer.
    #[test]
    fn goal_less_thread_delivers_queued_message_and_review_wakes() {
        for (wake, content) in [
            ("queued message", "please also add a regression test"),
            (
                "review attention",
                "A review is ready. Read cairn://p/proj/42/1/builder/create-pr",
            ),
        ] {
            let (mut stdin, requests) = scripted_stdin(vec![
                serde_json::json!({ "result": { "goal": null } }),
                serde_json::json!({ "result": { "turn": { "id": "provider-successor" } } }),
            ]);

            reconcile_app_server_goal(
                stdin.as_mut(),
                &mut GoalPauseClaim::default(),
                GoalReconciliation::Active,
                GoalIntent::On,
            )
            .unwrap_or_else(|error| panic!("{wake} status steer failed: {error}"));
            send_app_server_user_message(stdin.as_mut(), content)
                .unwrap_or_else(|error| panic!("{wake} did not reach turn/start: {error}"));

            let sent = requests.lock().expect("requests lock");
            assert_eq!(sent[0]["method"], "thread/goal/get", "{wake}");
            assert_eq!(sent[1]["method"], "turn/start", "{wake}");
            assert_eq!(sent[1]["params"]["input"][0]["text"], content, "{wake}");
        }
    }

    #[test]
    fn refusal_on_a_thread_that_does_have_a_goal_is_reported() {
        let (mut stdin, _requests) = scripted_stdin(vec![
            serde_json::json!({ "error": { "code": -32600, "message": "goal is budget limited" } }),
            serde_json::json!({ "result": { "goal": {
                "threadId": "thread-1", "objective": "assigned work", "status": "budgetLimited",
                "tokenBudget": 10, "tokensUsed": 10, "timeUsedSeconds": 0,
                "createdAt": 1, "updatedAt": 2
            } } }),
        ]);
        let error = reconcile_app_server_goal(
            stdin.as_mut(),
            &mut GoalPauseClaim::default(),
            GoalReconciliation::Active,
            GoalIntent::On,
        )
        .expect_err("a goal that exists but refuses the write is a real failure");
        assert!(
            error.contains("budget limited"),
            "unexpected error: {error}"
        );
    }

    /// The order a delivery speaks to Codex. A pause it may lift is lifted
    /// only after the message's own `turn/start`: activated first, the goal
    /// would start a turn of its own on the idle thread and take the message
    /// as a steer. A pause the delivery makes, with the goal turned off, comes
    /// before the send, since a pause starts nothing.
    #[test]
    fn delivery_lifts_a_paused_goal_only_after_its_turn_starts() {
        use crate::agent_process::process::GoalPauseOwner;
        let wait = GoalPauseOwner::DurableWait {
            wait_id: "wait-1".into(),
        };
        let resolved = GoalReactivation::OwnedConditionResolved(wait.clone());
        let owned = GoalPause::Owned(wait.clone());
        struct Case<'a> {
            name: &'static str,
            goal: Option<&'static str>,
            refusal: FakeRefusal,
            claim: Option<GoalPause>,
            trigger: Option<&'a GoalReactivation>,
            runnable: JobRunnable,
            intent: GoalIntent,
            methods: &'static [&'static str],
            result: Option<GoalReactivationResult>,
            claim_after: Option<GoalPause>,
        }
        let base = |name, goal| Case {
            name,
            goal,
            refusal: FakeRefusal::Nothing,
            claim: None,
            trigger: None,
            runnable: JobRunnable::Attested,
            intent: GoalIntent::On,
            methods: &["thread/goal/get", "turn/start"],
            result: Some(GoalReactivationResult::Active),
            claim_after: None,
        };
        let lifted = &["thread/goal/get", "turn/start", "thread/goal/set active"];
        for case in [
            Case {
                methods: lifted,
                result: Some(GoalReactivationResult::Lifted {
                    kind: "job_runnable",
                    id: None,
                }),
                ..base("runnable job lifts an unowned pause", Some("paused"))
            },
            Case {
                claim: Some(owned.clone()),
                trigger: Some(&resolved),
                runnable: JobRunnable::Unknown,
                methods: lifted,
                result: Some(GoalReactivationResult::Lifted {
                    kind: "durable_wait",
                    id: Some("wait-1".into()),
                }),
                ..base("resolved wait lifts its own pause", Some("paused"))
            },
            Case {
                intent: GoalIntent::Off,
                methods: &["thread/goal/get", "thread/goal/set paused", "turn/start"],
                result: Some(GoalReactivationResult::StillPaused {
                    cause: GoalPauseCause::OperatorOff,
                }),
                ..base("goal turned off pauses before the send", Some("active"))
            },
            Case {
                claim: Some(owned.clone()),
                result: Some(GoalReactivationResult::StillPaused {
                    cause: GoalPauseCause::Paused(owned.clone()),
                }),
                claim_after: Some(owned.clone()),
                ..base("owned pause without its trigger stays", Some("paused"))
            },
            Case {
                runnable: JobRunnable::Unknown,
                result: Some(GoalReactivationResult::StillPaused {
                    cause: GoalPauseCause::Unattributed,
                }),
                ..base("unattested job leaves the pause", Some("paused"))
            },
            Case {
                result: Some(GoalReactivationResult::StillPaused {
                    cause: GoalPauseCause::Complete,
                }),
                ..base("complete goal is left complete", Some("complete"))
            },
            base("active goal is left active", Some("active")),
            base("goal-less thread only delivers", None),
            Case {
                refusal: FakeRefusal::TurnStart,
                claim: Some(GoalPause::Interrupted),
                result: None,
                claim_after: Some(GoalPause::Interrupted),
                ..base("failed send activates nothing", Some("paused"))
            },
            Case {
                refusal: FakeRefusal::Activation,
                claim: Some(GoalPause::Interrupted),
                methods: &[
                    "thread/goal/get",
                    "turn/start",
                    "thread/goal/set active",
                    "thread/goal/get",
                ],
                result: Some(GoalReactivationResult::ActivationFailed),
                claim_after: Some(GoalPause::Interrupted),
                ..base("failed activation keeps the delivery", Some("paused"))
            },
        ] {
            let name = case.name;
            let (mut control, requests, _) =
                fake_goal_control_for_test(case.goal, case.refusal, "delivered", "provider-live");
            let mut claim = GoalPauseClaim::default();
            if let Some(cause) = case.claim {
                claim.stake(PauseIntent::Stake(cause));
            }
            let result = deliver_and_reactivate_app_server_goal(
                control.as_mut(),
                &mut claim,
                &cairn_models::interface::session::SessionInput {
                    content: &crate::agent_process::stdin::MessageContent::text("next"),
                    session_id: "session-1",
                    parent_tool_use_id: None,
                    author: cairn_models::interface::session::InputAuthor::Operator,
                },
                case.trigger,
                case.runnable,
                case.intent,
            );
            assert_eq!(result.ok(), case.result, "{name}");
            let methods: Vec<String> = requests
                .lock()
                .unwrap()
                .iter()
                .map(|request| match request["params"]["status"].as_str() {
                    Some(status) => format!("{} {status}", request["method"].as_str().unwrap()),
                    None => request["method"].as_str().unwrap().to_string(),
                })
                .collect();
            assert_eq!(methods, case.methods, "{name}");
            assert_eq!(claim.inspect(), case.claim_after, "{name}");
        }
    }

    #[test]
    fn admission_lifts_an_interrupted_goal_only_while_the_operator_has_it_on() {
        let goal = |status: &str, updated_at: i64| {
            serde_json::json!({ "result": { "goal": {
                "threadId": "thread-1", "objective": "assigned work", "status": status,
                "tokenBudget": null, "tokensUsed": 0, "timeUsedSeconds": 0,
                "createdAt": 1, "updatedAt": updated_at
            } } })
        };
        for (status, intent, responses, expected_methods, reactivated) in [
            (
                "paused",
                GoalIntent::On,
                vec![goal("paused", 2), goal("active", 3)],
                vec!["thread/goal/get", "thread/goal/set"],
                true,
            ),
            (
                "complete",
                GoalIntent::On,
                vec![goal("complete", 2)],
                vec!["thread/goal/get"],
                false,
            ),
            (
                "paused",
                GoalIntent::Off,
                vec![goal("paused", 2)],
                vec!["thread/goal/get"],
                false,
            ),
        ] {
            let (mut stdin, requests) = scripted_stdin(responses);
            let mut claim = GoalPauseClaim::default();
            claim.stake(PauseIntent::Stake(GoalPause::Interrupted));
            let result = reactivate_app_server_goal(
                stdin.as_mut(),
                &mut claim,
                Some(&GoalReactivation::Operator {
                    kind: "explicit_resume",
                    id: None,
                }),
                JobRunnable::Attested,
                intent,
            )
            .unwrap();
            assert_eq!(
                matches!(result, GoalReactivationResult::Lifted { .. }),
                reactivated,
                "{status} {intent:?}: {result:?}"
            );
            if intent == GoalIntent::Off {
                assert_eq!(
                    result,
                    GoalReactivationResult::StillPaused {
                        cause: GoalPauseCause::OperatorOff
                    }
                );
            }
            let methods: Vec<_> = requests
                .lock()
                .unwrap()
                .iter()
                .map(|request| request["method"].as_str().unwrap().to_string())
                .collect();
            assert_eq!(methods, expected_methods, "{status} {intent:?}");
        }
    }

    /// With the goal turned off, a delivery pauses a goal that is somehow still
    /// active, and a resolved wait spends its claim instead of activating, so
    /// turning the goal back on later does not wait on it forever.
    #[test]
    fn operator_off_pauses_an_active_goal_and_spends_a_resolved_wait() {
        let goal = |status: &str| {
            serde_json::json!({ "result": { "goal": {
                "threadId": "thread-1", "objective": "assigned work", "status": status,
                "tokenBudget": null, "tokensUsed": 0, "timeUsedSeconds": 0,
                "createdAt": 1, "updatedAt": 2
            } } })
        };
        let (mut stdin, requests) = scripted_stdin(vec![goal("active"), goal("paused")]);
        let owner = crate::agent_process::process::GoalPauseOwner::DurableWait {
            wait_id: "wait-1".into(),
        };
        let mut claim = GoalPauseClaim::default();
        claim.stake(PauseIntent::Stake(GoalPause::Owned(owner.clone())));

        let result = reactivate_app_server_goal(
            stdin.as_mut(),
            &mut claim,
            Some(&GoalReactivation::OwnedConditionResolved(owner)),
            JobRunnable::Attested,
            GoalIntent::Off,
        )
        .unwrap();

        assert_eq!(
            result,
            GoalReactivationResult::StillPaused {
                cause: GoalPauseCause::OperatorOff
            }
        );
        assert_eq!(claim.inspect(), None, "the resolved wait is spent");
        let sent = requests.lock().unwrap();
        assert_eq!(sent[1]["method"], "thread/goal/set");
        assert_eq!(sent[1]["params"]["status"], "paused");
    }

    #[test]
    fn status_update_requires_the_provider_to_acknowledge_the_requested_status() {
        let active_goal = serde_json::json!({ "result": { "goal": {
            "threadId": "thread-1", "objective": "assigned work", "status": "active",
            "tokenBudget": null, "tokensUsed": 0, "timeUsedSeconds": 0,
            "createdAt": 1, "updatedAt": 2
        } } });
        let (mut stdin, requests) = scripted_stdin(vec![active_goal.clone(), active_goal]);

        reconcile_app_server_goal(
            stdin.as_mut(),
            &mut GoalPauseClaim::default(),
            GoalReconciliation::Paused(crate::agent_process::process::JobPauseState::Blocked),
            GoalIntent::On,
        )
        .expect_err("an unapplied pause must not expose a suspension marker");
        assert_eq!(requests.lock().unwrap().len(), 2);
    }

    #[test]
    fn premature_goal_turn_is_paused_and_interrupted_by_notification_identity() {
        let paused_goal = serde_json::json!({ "result": { "goal": {
            "threadId": "thread-1", "objective": "assigned work", "status": "paused",
            "tokenBudget": null, "tokensUsed": 7, "timeUsedSeconds": 8,
            "createdAt": 1, "updatedAt": 2
        } } });
        let (mut stdin, requests) = scripted_stdin(vec![
            paused_goal.clone(),
            paused_goal,
            serde_json::Value::Null,
        ]);

        assert!(pause_goal_and_interrupt_provider_turn(
            stdin.as_mut(),
            &mut GoalPauseClaim::default(),
            "provider-premature",
            PauseIntent::Reassert
        )
        .unwrap());

        let sent = requests.lock().unwrap();
        assert_eq!(sent.len(), 3);
        assert_eq!(sent[1]["method"], "thread/goal/set");
        assert_eq!(sent[1]["params"]["status"], "paused");
        assert_eq!(sent[2]["method"], "turn/interrupt");
        assert_eq!(sent[2]["params"]["threadId"], "thread-1");
        assert_eq!(sent[2]["params"]["turnId"], "provider-premature");
        assert!(
            !sent.iter().any(|request| request["method"] == "turn/start"),
            "deferral never creates a replacement provider turn"
        );
    }

    #[test]
    fn user_interrupt_pauses_goal_before_idle_and_admission_reactivates_same_thread() {
        let goal = |status: &str| {
            serde_json::json!({
                "result": { "goal": {
                    "threadId": "thread-1", "objective": "assigned work", "status": status,
                    "tokenBudget": null, "tokensUsed": 7, "timeUsedSeconds": 8,
                    "createdAt": 1, "updatedAt": 2
                }}
            })
        };
        let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let client = std::sync::Arc::new(
            cairn_models::codex::app_server::AppServerClient::for_test_scripted(
                vec![
                    Ok(goal("active")),
                    Ok(goal("paused")),
                    Ok(serde_json::Value::Null),
                    Ok(goal("paused")),
                    Ok(serde_json::json!({ "result": { "turn": { "id": "turn-resumed" } } })),
                    Ok(goal("active")),
                ],
                requests.clone(),
            ),
        );
        let mut stdin: Box<dyn crate::agent_process::process::SessionControl> =
            Box::new(cairn_models::session::codex::CodexControl::new(
                client,
                "thread-1".to_string(),
                "/tmp/project".to_string(),
                None,
                None,
                None,
                std::sync::Arc::new(std::sync::Mutex::new(Some("turn-live".to_string()))),
            ));

        let mut claim = GoalPauseClaim::default();
        assert!(pause_goal_and_interrupt_app_server_turn(
            stdin.as_mut(),
            &mut claim,
            PauseIntent::Stake(GoalPause::Interrupted),
            cairn_models::interface::session::InterruptCause::OperatorStop,
        )
        .unwrap());
        {
            let sent = requests.lock().unwrap();
            assert_eq!(
                sent.len(),
                3,
                "provider idle must not receive a successor turn/start"
            );
            assert_eq!(sent[1]["method"], "thread/goal/set");
            assert_eq!(sent[1]["params"]["status"], "paused");
            assert!(
                sent[1]["params"].get("objective").is_none(),
                "interrupt preserves the unfinished objective"
            );
            assert_eq!(sent[2]["method"], "turn/interrupt");
            assert_eq!(sent[2]["params"]["threadId"], "thread-1");
            assert_eq!(sent[2]["params"]["turnId"], "turn-live");
        }

        assert!(matches!(
            deliver_and_reactivate_app_server_goal(
                stdin.as_mut(),
                &mut claim,
                &cairn_models::interface::session::SessionInput {
                    content: &crate::agent_process::stdin::MessageContent::text(
                        "continue after my interrupt"
                    ),
                    session_id: "session-1",
                    parent_tool_use_id: None,
                    author: cairn_models::interface::session::InputAuthor::Operator,
                },
                None,
                JobRunnable::Attested,
                GoalIntent::On,
            )
            .unwrap(),
            GoalReactivationResult::Lifted { .. }
        ));

        let sent = requests.lock().unwrap();
        assert_eq!(sent[3]["method"], "thread/goal/get");
        assert_eq!(sent[4]["method"], "turn/start");
        assert_eq!(sent[4]["params"]["threadId"], "thread-1");
        assert_eq!(
            sent[4]["params"]["input"][0]["text"],
            "continue after my interrupt"
        );
        assert_eq!(sent[5]["method"], "thread/goal/set");
        assert_eq!(sent[5]["params"]["status"], "active");
    }
}

/// Cairn's own `CODEX_HOME`, `<cairn home>/codex`, shared by every Codex
/// process Cairn spawns so the user's `~/.codex` is never read (see
/// `cairn_models::session::codex::home`). Under the resolved home, so a dev
/// build keeps its Codex state out of the production home.
pub(crate) fn cairn_codex_home() -> std::path::PathBuf {
    cairn_common::paths::cairn_home().join("codex")
}
