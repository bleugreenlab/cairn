use super::lifecycle::{continue_job_impl_with_intent, ContinuationIntent};
use super::speech::ResumeMessage;
use super::*;
use crate::agent_process::process::GoalPauseOwner;

#[derive(Serialize, Deserialize)]
#[doc(hidden)]
pub struct HeldContinuation {
    pub(super) cause: WakeCause,
    pub operator_goal: Option<(String, Option<String>)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) spoken: Option<ResumeMessage<'static>>,
    // WHY: persisted holds and queued launches from earlier builds carry their text here.
    #[serde(default, skip_serializing)]
    pub(super) message: Option<String>,
    #[serde(default, skip_serializing)]
    pub(super) message_cites: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub opens_as_operator: bool,
    pub(super) suppress_user_event: bool,
    pub(super) suppress_self_suspend_note: bool,
    // WHY: only holds saved by earlier builds name the turn they were minted with.
    #[serde(default, skip_serializing)]
    pub(super) preclaimed_successor_turn_id: Option<String>,
    // WHY: these turns are settled and never run. `cairn_db::held_continuation` reads them to tell
    // which answers this hold took, including after it is released.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) carried_turns: Vec<String>,
    pub(super) answers_open_tool_call: bool,
    pub(super) goal_owner: Option<(String, String)>,
    pub force_digest_reseed: bool,
    pub reseed_reason: Option<String>,
    pub supersede_pending_retry: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) restart_target_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub carried_thread_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) reporter_uri: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) leave_goal_untouched: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub delivers_queued: bool,
}
impl HeldContinuation {
    #[doc(hidden)]
    pub fn capture(
        message: Option<&ResumeMessage<'_>>,
        context: Option<&ResumeContext>,
        intent: &ContinuationIntent,
        cause: WakeCause,
    ) -> Self {
        let c = context.cloned().unwrap_or_default();
        let operator_goal = match &c.goal_reactivation {
            Some(GoalReactivation::Operator { kind, id }) => {
                Some(((*kind).to_string(), id.clone()))
            }
            _ => None,
        };
        let goal_owner = match c.goal_reactivation {
            Some(GoalReactivation::OwnedConditionResolved(owner)) => {
                Some((owner.kind().into(), owner.id().into()))
            }
            _ => None,
        };
        let mut carried_turns = c.carried_turns;
        // WHY: a durable wait keeps its turn and retries in it, so no hold may settle that turn.
        if c.answers_durable_wait.is_none() {
            for turn in [c.preclaimed_successor_turn_id, c.preclaimed_retry_turn_id]
                .into_iter()
                .flatten()
            {
                if !carried_turns.contains(&turn) {
                    carried_turns.push(turn);
                }
            }
        }
        Self {
            cause,
            operator_goal,
            spoken: message.map(|message| message.clone().into_owned()),
            message: None,
            message_cites: None,
            opens_as_operator: false,
            suppress_user_event: c.suppress_user_event,
            suppress_self_suspend_note: c.suppress_self_suspend_note,
            preclaimed_successor_turn_id: None,
            carried_turns,
            answers_open_tool_call: c.answers_open_tool_call,
            goal_owner,
            supersede_pending_retry: c.supersede_pending_retry,
            force_digest_reseed: matches!(intent, ContinuationIntent::ForceDigestReseed { .. }),
            reseed_reason: match intent {
                ContinuationIntent::ForceDigestReseed { reason } => reason.clone(),
                _ => None,
            },
            restart_target_turn_id: c.restart_target_turn_id,
            carried_thread_message_id: c.carried_thread_message_id,
            reporter_uri: c.reporter_uri,
            leave_goal_untouched: c.leave_goal_untouched,
            delivers_queued: c.delivers_queued && message.is_none(),
        }
    }

    #[doc(hidden)]
    pub fn resume_message(&self) -> Option<ResumeMessage<'static>> {
        self.spoken.clone().or_else(|| {
            self.message
                .as_deref()
                .map(|text| ResumeMessage::unattributed(text, self.message_cites.as_deref()))
        })
    }

    pub(super) fn carried(&self) -> Vec<String> {
        self.preclaimed_successor_turn_id
            .iter()
            .chain(&self.carried_turns)
            .cloned()
            .collect()
    }

    pub(super) fn goal_owner(&self) -> Option<GoalPauseOwner> {
        let (kind, id) = self.goal_owner.clone()?;
        match kind.as_str() {
            "durable_wait" => Some(GoalPauseOwner::DurableWait { wait_id: id }),
            "dependency_wait" => Some(GoalPauseOwner::DependencyWait { parked_turn_id: id }),
            "user_input" => Some(GoalPauseOwner::UserInput { request_id: id }),
            _ => None,
        }
    }
}

pub(super) fn hold_for_queue(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    message: Option<&ResumeMessage<'_>>,
    context: Option<&ResumeContext>,
    intent: &ContinuationIntent,
    cause: WakeCause,
) -> Result<(), String> {
    let durable_wait = context.and_then(|context| context.answers_durable_wait.as_deref());
    let (subject, unstarted_turn) = match durable_wait {
        // WHY: a wait resumes from its own row, which names the pending turn it continues in.
        Some(wait_id) => (
            serde_json::json!({ "durable_wait": wait_id }).to_string(),
            None,
        ),
        None => (
            serde_json::to_string(&HeldContinuation::capture(message, context, intent, cause))
                .map_err(|error| error.to_string())?,
            context.and_then(|context| {
                context
                    .preclaimed_successor_turn_id
                    .clone()
                    .or_else(|| context.preclaimed_retry_turn_id.clone())
            }),
        ),
    };
    let settled = unstarted_turn.clone();
    run_db_borrowed(cairn_attention::wakes::provider_limits::arm_queue_resume(
        db,
        job_id,
        subject,
        unstarted_turn,
        orch.services.clock.now(),
    ))?;
    if let Some(turn_id) = settled {
        let change = run_db_borrowed(async {
            Ok::<_, String>(crate::notify::turn_db_change_for_id(db, &turn_id, "update").await)
        })?;
        let _ = orch.services.emitter.emit("db-change", change);
    }
    Ok(())
}

pub(crate) fn resume_held_continuation(
    orch: &Orchestrator,
    job_id: &str,
    subject: &str,
    hold_id: &str,
    cause: WakeCause,
) -> Result<Run, String> {
    let held: HeldContinuation =
        serde_json::from_str(subject).map_err(|e| format!("invalid held continuation: {e}"))?;
    let message = held.resume_message();
    let operator_goal = held
        .operator_goal
        .clone()
        .map(|(kind, id)| {
            let kind = match kind.as_str() {
                "operator_message" => "operator_message",
                "explicit_resume" => "explicit_resume",
                _ => return Err("held goal reactivation has an unknown kind".to_string()),
            };
            Ok(GoalReactivation::Operator { kind, id })
        })
        .transpose()?;
    let goal_owner = held.goal_owner();
    let carried_turns = held.carried();
    if let Some(GoalPauseOwner::UserInput { request_id }) = &goal_owner {
        run_db_borrowed(async {
            let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
                .await
                .map_err(|error| error.to_string())?;
            crate::runs::host_wait_successor::clear_resume_error(orch, &db, request_id).await
        })?;
    }
    let goal_reactivation = goal_owner
        .map(GoalReactivation::OwnedConditionResolved)
        .or(operator_goal);
    let intent = if held.force_digest_reseed {
        ContinuationIntent::ForceDigestReseed {
            reason: held.reseed_reason,
        }
    } else {
        ContinuationIntent::Normal
    };
    continue_job_impl_with_intent(
        if cause.is_addressed() {
            cause
        } else {
            held.cause
        },
        orch,
        job_id,
        message,
        None,
        Some(ResumeContext {
            resolving_hold_id: Some(hold_id.to_string()),
            carried_turns,
            supersede_pending_retry: held.supersede_pending_retry,
            suppress_user_event: held.suppress_user_event,
            suppress_self_suspend_note: held.suppress_self_suspend_note,
            answers_open_tool_call: held.answers_open_tool_call,
            goal_reactivation,
            restart_target_turn_id: held.restart_target_turn_id,
            carried_thread_message_id: held.carried_thread_message_id,
            reporter_uri: held.reporter_uri,
            leave_goal_untouched: held.leave_goal_untouched,
            delivers_queued: held.delivers_queued,
            credential_access: Some(crate::credentials::CredentialAccess::NoPrompt),
            ..Default::default()
        }),
        intent,
    )
}
