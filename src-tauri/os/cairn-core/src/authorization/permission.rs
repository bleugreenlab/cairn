pub(crate) mod answer_authorization;
pub use crate::authorization::containment_grants;

use crate::agent_process::process::GoalPauseOwner;
use crate::authorization::handoff::issue_id_for_run_conn;
pub use crate::authorization::handoff::{
    ensure_wait_resolved_successor, recompute_issue_status_for_issue, withdrawn_cause,
    withdrawn_notice, WaitSuccessor,
};
pub(crate) use crate::authorization::handoff::{
    withdraw_permission_request, yield_turn_for_host, HandBack, HandBackPolicy, Handoff, Withdrawal,
};
use crate::backends::{stdin, AgentPermissions};
use crate::callback::types::McpCallbackRequest;
use crate::models::TurnState;
use crate::models::{ExecutionSnapshot, Fence, TurnYieldReason};
use crate::orchestrator::Orchestrator;
use cairn_common::authorization::AuthorityLifetimeKind;
use cairn_common::identity::{
    AppearanceSnapshot, AppearanceTransport, PrincipalPosition, PrincipalRef,
};
use cairn_common::ids;
use cairn_core_base::handoff::WithdrawalCause;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;

use crate::runs::host_wait_successor::{
    continue_into_host_wait_successor, ensure_host_wait_successor_conn, record_resume_error,
    start_inline_host_wait_successor, HostWaitAnswer, HostWaitKind, HostWaitSuccessor,
};

use crate::authorization::ask_resolution::OPERATOR_PENDING_REFUSAL;

#[doc(hidden)]
pub enum PermissionWait {
    Decided(String),
    Suspended,
    Unavailable(String),
    Withdrawn(WithdrawalCause),
}

#[doc(hidden)]
pub mod test_hooks {
    #[cfg(any(test, feature = "test-utils"))]
    thread_local! {
        static EARLY_WITHDRAWN_READ_MISSES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn miss_early_withdrawn_read(miss: bool) {
        EARLY_WITHDRAWN_READ_MISSES.with(|cell| cell.set(miss));
    }

    pub(super) fn early_withdrawn_read_misses() -> bool {
        #[cfg(any(test, feature = "test-utils"))]
        {
            EARLY_WITHDRAWN_READ_MISSES.with(|cell| cell.get())
        }
        #[cfg(not(any(test, feature = "test-utils")))]
        {
            false
        }
    }
}

#[doc(hidden)]
pub fn recovered_permission_answer(
    decision: PermissionDecision,
    provenance: &crate::authorization::ask_resolution::AskResolution,
) -> Result<PermissionAnswer, String> {
    let transport =
        serde_json::from_value(serde_json::Value::String(provenance.winner_surface.clone()))
            .map_err(|error| {
                format!(
                    "invalid stored permission winner surface {:?}: {error}",
                    provenance.winner_surface
                )
            })?;
    let surface = AnswerSurface::from_transport(transport)?;
    let mut answer = PermissionAnswer::from_surface(decision, surface)
        .with_containment_scope(PermissionScope::Once);
    answer.provenance_resolution_id = Some(provenance.resolution_id.clone());
    if !provenance.winner_actor.is_empty() {
        answer = answer.with_actor(provenance.winner_actor.clone());
    }

    if transport == AppearanceTransport::ChannelReply
        && !provenance.winner_provider.is_empty()
        && !provenance.winner_conversation.is_empty()
    {
        answer = answer.with_channel(
            provenance.winner_provider.clone(),
            provenance.winner_conversation.clone(),
        );
    }
    Ok(answer)
}

fn stored_permission_choice(answer: &str) -> Result<(PermissionDecision, PermissionScope), String> {
    match answer {
        "allow" => Ok((PermissionDecision::Allow, PermissionScope::Once)),
        "allow_session" => Ok((PermissionDecision::Allow, PermissionScope::Session)),
        "deny" => Ok((PermissionDecision::Deny, PermissionScope::Once)),
        value => Err(format!("invalid stored permission winner answer {value:?}")),
    }
}

pub(super) fn recover_permission_winner(
    winner: &super::ask_resolution::AskResolution,
) -> Result<Option<PermissionAnswer>, String> {
    // WHY: operator permission decisions require fresh verified approval. The
    // claim stores attribution, not the evidence that conveys operator authority.
    if stored_winner_transport(winner).is_some_and(is_operator_transport) {
        return Ok(None);
    }
    let (decision, scope) = stored_permission_choice(&winner.answer)?;
    Ok(Some(
        recovered_permission_answer(decision, winner)?.with_containment_scope(scope),
    ))
}

#[doc(hidden)]
pub struct InlinePermissionAnswer {
    response: String,
    session_grant: Option<(String, String)>,
}

impl From<String> for InlinePermissionAnswer {
    fn from(response: String) -> Self {
        Self {
            response,
            session_grant: None,
        }
    }
}

#[derive(Default)]
#[doc(hidden)]
pub struct PermissionWaiters(
    std::sync::Mutex<
        std::collections::HashMap<String, tokio::sync::oneshot::Sender<InlinePermissionAnswer>>,
    >,
);

#[doc(hidden)]
pub fn call_waiter_key(run_id: &str, tool_use_id: &str) -> Option<String> {
    (!tool_use_id.is_empty()).then(|| format!("call\u{0}{run_id}\u{0}{tool_use_id}"))
}

impl PermissionWaiters {
    #[doc(hidden)]
    pub fn register(&self, id: String) -> PermissionWaiter<'_> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        self.0.lock().unwrap().insert(id.clone(), sender);
        PermissionWaiter {
            waiters: self,
            id,
            receiver,
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn is_empty(&self) -> bool {
        self.0.lock().unwrap().is_empty()
    }

    #[doc(hidden)]
    pub fn deliver(&self, id: &str, answer: InlinePermissionAnswer) -> bool {
        // WHY: send inside the critical section: a budget expiry that loses the removal race must
        // already see the answer in its receiver.
        self.0
            .lock()
            .unwrap()
            .remove(id)
            .is_some_and(|sender| sender.send(answer).is_ok())
    }
}

#[doc(hidden)]
pub struct PermissionWaiter<'a> {
    waiters: &'a PermissionWaiters,
    id: String,
    receiver: tokio::sync::oneshot::Receiver<InlinePermissionAnswer>,
}

impl PermissionWaiter<'_> {
    #[doc(hidden)]
    pub fn relinquish(&mut self) -> Option<InlinePermissionAnswer> {
        self.waiters.0.lock().unwrap().remove(&self.id);
        self.receiver.try_recv().ok()
    }
}

impl Drop for PermissionWaiter<'_> {
    fn drop(&mut self) {
        self.waiters.0.lock().unwrap().remove(&self.id);
    }
}

#[doc(hidden)]
pub async fn await_permission_decision(
    orch: &Orchestrator,
    run_id: &str,
    tool_use_id: &str,
    tool_name: &str,
    tool_input: &serde_json::Value,
    mut handoff: Handoff,
) -> PermissionWait {
    if let Some(service) = orch.project_services.runs.get(run_id) {
        let refusal = format!(
            "service `{}` cannot raise a permission prompt for `{tool_name}`: a service call has \
             no turn to answer it, so it is refused",
            service.service
        );
        orch.project_services
            .runs
            .note_prompt_refusal(run_id, &refusal);
        crate::project_services::note_refusal(orch, &service, tool_name, &refusal).await;
        return PermissionWait::Unavailable(refusal);
    }
    let inline_child = crate::callback::delivery::serving_inline_child();
    if inline_child && crate::callback::delivery::inline_wait_budget(handoff.budget()).is_zero() {
        return PermissionWait::Withdrawn(WithdrawalCause::InlineDeadline);
    }
    let services = &orch.services;
    // WHY: a team run's request row is FK'd to a replica-resident run, so its id carries the run's
    // team prefix or response routing fails closed.
    let request_id = ids::mint_child(run_id);
    let now = chrono::Utc::now().timestamp() as i32;
    let process_turn_id = orch.process_state.get_current_turn_id(run_id);
    let tool_input_json = serde_json::to_string(tool_input).unwrap_or_default();
    let batch_crossing = parse_crossing_detail(&tool_input_json)
        .as_ref()
        .is_some_and(CrossingDetail::is_batch);
    let mut batch_wait =
        batch_crossing.then(|| orch.permission_waiters.register(request_id.clone()));
    let mut call_wait = (!batch_crossing
        && super::authority_prompt::parse_authority_detail(&tool_input_json).is_some())
    .then(|| call_waiter_key(run_id, tool_use_id))
    .flatten()
    .map(|key| orch.permission_waiters.register(key));

    let (yielded_turn, perm_segment, current_turn_id) = match orch
        .db
        .local
        .write(|conn| {
            let request_id = request_id.clone();
            let run_id = run_id.to_string();
            let tool_use_id = tool_use_id.to_string();
            let tool_name = tool_name.to_string();
            let tool_input_json = tool_input_json.clone();
            let process_turn_id = process_turn_id.clone();
            Box::pin(async move {
                let job_id = {
                    let mut rows = conn
                        .query(
                            "SELECT job_id FROM runs WHERE id = ?1 LIMIT 1",
                            params![run_id.as_str()],
                        )
                        .await?;
                    match rows.next().await? {
                        Some(row) => row.opt_text(0)?,
                        None => None,
                    }
                };

                // WHY: in the warm-reuse window the live process can lack a turn the job has
                // already persisted; a job-owned request must never store a NULL turn.
                let current_turn_id = match process_turn_id {
                    Some(turn_id) => Some(turn_id),
                    None => match job_id.as_deref() {
                        Some(owning_job_id) => {
                            let mut turn_rows = conn
                                .query(
                                    "SELECT current_turn_id FROM jobs WHERE id = ?1 LIMIT 1",
                                    params![owning_job_id],
                                )
                                .await?;
                            match turn_rows.next().await? {
                                Some(turn_row) => turn_row.opt_text(0)?,
                                None => None,
                            }
                        }
                        None => None,
                    },
                };

                let uri_segment = if job_id.is_some() {
                    let mut count_rows = conn
                        .query(
                            "SELECT COUNT(*) FROM permission_requests pr \
                             JOIN runs r ON pr.run_id = r.id \
                             WHERE r.job_id = (SELECT job_id FROM runs WHERE id = ?1)",
                            params![run_id.as_str()],
                        )
                        .await?;
                    let ordinal = count_rows
                        .next()
                        .await?
                        .and_then(|row| row.i64(0).ok())
                        .unwrap_or(0)
                        + 1;
                    Some(format!("perm-{}", ordinal))
                } else {
                    None
                };

                conn.execute(
                    "
                    INSERT INTO permission_requests (
                        id, run_id, job_id, tool_use_id, tool_name, tool_input,
                        status, created_at, turn_id, uri_segment
                    )
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'pending', ?7, ?8, ?9)
                    ",
                    params![
                        request_id.as_str(),
                        run_id.as_str(),
                        job_id.as_deref(),
                        tool_use_id.as_str(),
                        tool_name.as_str(),
                        tool_input_json.as_str(),
                        now,
                        current_turn_id.as_deref(),
                        uri_segment.as_deref()
                    ],
                )
                .await?;
                let _ = cairn_db::stored_status::notifications::permission_filed(
                    conn,
                    &request_id,
                    job_id.as_deref(),
                    i64::from(now),
                )
                .await?;

                // WHY: retiring the outer run-batch wait in this transaction leaves the call one
                // continuation owner under any serialization order.
                match crate::runs::durable_suspend::relinquish_to_inner_wait(
                    conn,
                    &run_id,
                    &tool_use_id,
                )
                .await?
                {
                    crate::runs::durable_suspend::RelinquishOutcome::Absent
                    | crate::runs::durable_suspend::RelinquishOutcome::Transferred => {}
                    crate::runs::durable_suspend::RelinquishOutcome::AlreadyClaimed => {
                        let inherited = match current_turn_id.as_deref() {
                            Some(turn_id) if batch_crossing => {
                                crate::runs::durable_suspend::inherits_batch_permission_transfer(
                                    conn,
                                    &run_id,
                                    &tool_use_id,
                                    turn_id,
                                )
                                .await?
                            }
                            _ => false,
                        };
                        if !inherited {
                            return Err(DbError::internal(
                                "outer wait already owns permission continuation",
                            ));
                        }
                    }
                }

                let yielded_turn = if let Some(ref turn_id) = current_turn_id {
                    match yield_turn_for_host(conn, turn_id, TurnYieldReason::Permission).await {
                        Ok(yielded) => yielded,
                        Err(e) if batch_crossing => return Err(e),
                        Err(e) => {
                            log::warn!("Failed to yield turn {} for permission: {}", turn_id, e);
                            false
                        }
                    }
                } else {
                    false
                };

                match issue_id_for_run_conn(conn, &run_id).await {
                    Ok(issue_id) => {
                        if let Some(ref job_id) = job_id {
                            if let Err(e) =
                                crate::transitions::outcome::recompute_job_owner_attention_conn(
                                    conn,
                                    job_id,
                                    issue_id.as_deref(),
                                )
                                .await
                            {
                                log::warn!("Failed to recompute owner attention for {job_id}: {e}");
                            }
                        }
                    }
                    Err(e) => log::warn!("Failed to look up issue for run {}: {}", run_id, e),
                }

                Ok((yielded_turn, uri_segment, current_turn_id))
            })
        })
        .await
    {
        Ok(values) => values,
        Err(e) => {
            return PermissionWait::Unavailable(format!(
                "permission service unavailable: failed to store request: {e}"
            ));
        }
    };

    if let (None, Some(cause)) = (&batch_wait, handoff.observed()) {
        return withdraw_inline_wait(
            orch,
            run_id,
            &request_id,
            tool_use_id,
            current_turn_id.as_deref(),
            cause.into(),
        )
        .await;
    }
    let mut cell_withdrawal = InlineChildWithdrawal {
        armed: inline_child.then(|| {
            (
                orch.clone(),
                run_id.to_string(),
                request_id.clone(),
                tool_use_id.to_string(),
                current_turn_id.clone(),
            )
        }),
    };

    // WHY: AwaitingHost is not GC-safe while the process holds the continuation.
    if let Some(ref turn_id) = current_turn_id {
        orch.process_state.yield_for_host(run_id, turn_id);
    }
    let turn_owner = current_turn_id
        .as_deref()
        .and_then(|turn_id| orch.process_state.capture_turn_owner(run_id, turn_id));

    let _ = services.emitter.emit(
        "permission-request",
        serde_json::json!({
            "requestId": request_id,
            "runId": run_id,
            "toolUseId": tool_use_id,
            "toolName": tool_name,
            "input": tool_input,
        }),
    );
    let change =
        crate::notify::permission_request_db_change_for_id(&orch.db.local, &request_id, "insert")
            .await;
    let _ = services.emitter.emit("db-change", change);
    if yielded_turn {
        if let Some(turn_id) = current_turn_id.as_deref() {
            let change =
                crate::notify::turn_db_change_for_id(&orch.db.local, turn_id, "update").await;
            let _ = services.emitter.emit("db-change", change);
        }
    }

    emit_permission_attention(
        orch,
        run_id,
        tool_name,
        tool_use_id,
        tool_input,
        perm_segment.as_deref(),
    )
    .await;

    let mut rx = orch.permission_responses.subscribe();
    let budget = tokio::time::sleep(crate::callback::delivery::inline_wait_budget(
        handoff.budget(),
    ));
    tokio::pin!(budget);
    enum Woke {
        Answer(Result<InlinePermissionAnswer, &'static str>),
        Budget,
        Closed(WithdrawalCause),
    }
    let mut waiting_on = request_id.clone();
    let woke = {
        let waiting_on = &mut waiting_on;
        let answer = async {
            if let Some(wait) = batch_wait.as_mut() {
                return (&mut wait.receiver)
                    .await
                    .map_err(|_| "Batch answer channel closed");
            }
            let mut delivered = call_wait.as_mut().map(|wait| &mut wait.receiver);
            loop {
                let message = tokio::select! {
                    biased;
                    answer = async {
                        match delivered.as_mut() {
                            Some(receiver) => (&mut **receiver).await,
                            None => std::future::pending().await,
                        }
                    } => match answer {
                        Ok(answer) => return Ok(answer),
                        Err(_) => {
                            delivered = None;
                            continue;
                        }
                    },
                    message = rx.recv() => message,
                };
                match message {
                    Ok((id, response)) if id == *waiting_on => match replaced_by(&response) {
                        Some(replacement) => *waiting_on = replacement,
                        None => return Ok(response.into()),
                    },
                    Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        return Err("Channel closed");
                    }
                }
            }
        };
        tokio::select! {
            biased;
            answer = answer => Woke::Answer(answer),
            cause = handoff.closed() => Woke::Closed(cause.into()),
            _ = &mut budget => Woke::Budget,
        }
    };
    // WHY: leave the registration before deciding to park or withdraw: an earlier delivery is taken
    // here, and a later one finds no waiter, so its resolver resumes the run durably.
    let woke = match woke {
        Woke::Budget | Woke::Closed(_) | Woke::Answer(Err(_)) => match batch_wait
            .as_mut()
            .or(call_wait.as_mut())
            .and_then(PermissionWaiter::relinquish)
        {
            Some(response) => Woke::Answer(Ok(response)),
            None => woke,
        },
        woke => woke,
    };
    // WHY: a handoff can close in the same instant as the budget, so closure is re-read on every
    // path that would park.
    let woke = match woke {
        Woke::Answer(Err(_)) | Woke::Budget => match handoff.observed() {
            Some(cause) => Woke::Closed(cause.into()),
            None => woke,
        },
        woke => woke,
    };
    let woke = match woke {
        Woke::Answer(Err(_)) | Woke::Budget if inline_child => {
            Woke::Closed(WithdrawalCause::InlineDeadline)
        }
        woke => woke,
    };
    cell_withdrawal.armed = None;
    if matches!(woke, Woke::Answer(Err(_)) | Woke::Budget) {
        waiting_on = card_owning_call(&orch.db.local, waiting_on).await;
    }

    match woke {
        Woke::Closed(cause) => {
            withdraw_inline_wait(
                orch,
                run_id,
                &waiting_on,
                tool_use_id,
                current_turn_id.as_deref(),
                cause,
            )
            .await
        }
        Woke::Answer(Ok(InlinePermissionAnswer {
            response,
            session_grant,
        })) => {
            if let Some(ref pred_turn_id) = current_turn_id {
                if let Err(error) = start_inline_host_wait_successor(
                    orch,
                    &orch.db.local,
                    run_id,
                    pred_turn_id,
                    turn_owner.as_ref(),
                    HostWaitKind::Permission,
                )
                .await
                {
                    record_resume_error(
                        orch,
                        &orch.db.local,
                        HostWaitKind::Permission,
                        &waiting_on,
                        &error,
                    )
                    .await;
                    let answer = answer_word(&response);
                    let carried = if resumed_by_answer(&response) {
                        "The answer's own resume carries the act to the job.".to_string()
                    } else {
                        tell_job_of_unperformed_answer(
                            orch,
                            run_id,
                            &waiting_on,
                            &unperformed_answer_notice(
                                &prompt_subject(tool_name, tool_input),
                                answer,
                            ),
                        )
                        .await
                    };
                    return PermissionWait::Unavailable(format!(
                        "The permission answer ({answer}) was recorded, but this inline call no longer owns its continuation: {error}. {carried}"
                    ));
                }
            }
            if let Some((session, key)) = session_grant {
                orch.containment_grants.grant_crossing(&session, &key);
            }
            PermissionWait::Decided(response)
        }
        Woke::Answer(Err(msg)) => {
            log::warn!("Permission wait channel ended for run {}: {}", run_id, msg);
            crate::orchestrator::lifecycle::suspend_run_for_durable_wait_after_handoff(
                orch,
                run_id,
                "permission_wait_suspended",
                turn_owner,
                GoalPauseOwner::UserInput {
                    request_id: waiting_on.clone(),
                },
            );
            PermissionWait::Suspended
        }
        Woke::Budget => {
            crate::orchestrator::lifecycle::suspend_run_for_durable_wait_after_handoff(
                orch,
                run_id,
                "permission_wait_suspended",
                turn_owner,
                GoalPauseOwner::UserInput {
                    request_id: waiting_on.clone(),
                },
            );
            PermissionWait::Suspended
        }
    }
}

#[cfg(feature = "test-utils")]
pub async fn await_permission_for_test(
    orch: &Orchestrator,
    run_id: &str,
    tool_use_id: &str,
    tool_name: &str,
    tool_input: &serde_json::Value,
) -> &'static str {
    match await_permission_answer_for_test(orch, run_id, tool_use_id, tool_name, tool_input).await {
        Ok(_) => "decided",
        Err(outcome) => outcome,
    }
}

#[cfg(feature = "test-utils")]
pub async fn await_permission_answer_for_test(
    orch: &Orchestrator,
    run_id: &str,
    tool_use_id: &str,
    tool_name: &str,
    tool_input: &serde_json::Value,
) -> Result<String, &'static str> {
    match await_permission_decision(
        orch,
        run_id,
        tool_use_id,
        tool_name,
        tool_input,
        Handoff::Unwatched,
    )
    .await
    {
        PermissionWait::Decided(response) => Ok(response),
        PermissionWait::Suspended => Err("suspended"),
        PermissionWait::Unavailable(_) => Err("unavailable"),
        PermissionWait::Withdrawn(_) => Err("withdrawn"),
    }
}

pub async fn file_foreign_queue_move_ask(
    orch: &Orchestrator,
    detail: &super::authority_prompt::AuthorityPromptDetail,
) -> Result<(), String> {
    let card = QueueMoveAsk::new(detail)?;
    let now = orch.services.clock.now();
    let filed = card.clone();
    let segment = orch
        .db
        .local
        .write(move |conn| {
            let card = filed.clone();
            Box::pin(async move { card.file_conn(conn, now).await })
        })
        .await
        .map_err(|error| format!("Could not file the queue move ask: {error}"))?;
    card.announce(orch, &segment).await;
    Ok(())
}

pub async fn tell_queue_move_owner(
    orch: &Orchestrator,
    owner_thread_id: &str,
    line: &str,
    key: &str,
) {
    use crate::orchestrator::attention_push::{push, Boundary, Wake};
    let job = orch
        .db
        .local
        .query_opt_text(
            format!(
                "SELECT j.id FROM jobs j WHERE j.thread_id = ?1 AND {}
                 ORDER BY j.created_at DESC, j.rowid DESC LIMIT 1",
                crate::threads::SESSION_JOB_SHAPE
            ),
            params![owner_thread_id],
        )
        .await;
    let job = match job {
        Ok(Some(job)) => job,
        Ok(None) => return,
        Err(error) => {
            log::warn!("queue move {key}: the owner's session could not be read: {error}");
            return;
        }
    };
    if let Err(error) = push(
        &orch.db.local,
        &job,
        line,
        Wake::Passive,
        Boundary::Event,
        &format!("queue-moved-by-other:{key}"),
    )
    .await
    {
        log::warn!("queue move {key}: the owner could not be told: {error}");
    }
}

#[derive(Clone)]
pub(crate) struct QueueMoveAsk {
    run_id: String,
    request_id: String,
    tool_use_id: String,
    input: serde_json::Value,
}

impl QueueMoveAsk {
    pub(crate) fn new(
        detail: &super::authority_prompt::AuthorityPromptDetail,
    ) -> Result<Self, String> {
        let run_id = detail
            .request
            .run_id
            .clone()
            .ok_or("Queue ask has no run")?;
        let request_id = ids::mint_child(&run_id);
        let tool_use_id = detail
            .request
            .tool_use_id
            .clone()
            .unwrap_or_else(|| request_id.clone());
        let input = serde_json::to_value(detail).map_err(|error| error.to_string())?;
        Ok(Self {
            run_id,
            request_id,
            tool_use_id,
            input,
        })
    }

    pub(crate) fn set_preview(
        &mut self,
        preview: &cairn_common::authorization::QueueMovePreview,
    ) -> Result<(), String> {
        self.input["authority"]["facts"]["queue_move"] =
            serde_json::to_value(preview).map_err(|error| error.to_string())?;
        Ok(())
    }

    pub(crate) async fn file_conn(
        &self,
        conn: &cairn_core_base::storage::TrackedConnection,
        now: i64,
    ) -> Result<String, DbError> {
        let Self {
            run_id,
            request_id,
            tool_use_id,
            input,
        } = self;
        let input_json = input.to_string();
        let mut rows = conn
            .query(
                "SELECT job_id FROM runs WHERE id=?1",
                params![run_id.as_str()],
            )
            .await?;
        let job = rows
            .next()
            .await?
            .ok_or_else(|| DbError::Row("Queue ask run not found".into()))?
            .opt_text(0)?;
        drop(rows);
        let job = job.ok_or_else(|| DbError::Row("Queue ask has no owning job".into()))?;
        let mut rows = conn
            .query(
                "SELECT COUNT(*) + 1 FROM permission_requests WHERE job_id=?1",
                params![job.as_str()],
            )
            .await?;
        let ordinal = rows
            .next()
            .await?
            .ok_or_else(|| DbError::Row("Queue ask ordinal query returned no row".into()))?
            .i64(0)?;
        drop(rows);
        let segment = format!("perm-{ordinal}");
        conn.execute(
                "INSERT INTO permission_requests(id,run_id,job_id,tool_use_id,tool_name,tool_input,status,created_at,uri_segment)
                 VALUES(?1,?2,?3,?4,'write',?5,'pending',?6,?7)",
                params![request_id.as_str(),run_id.as_str(),job.as_str(),tool_use_id.as_str(),input_json.as_str(),now,segment.as_str()],
            ).await?;
        let _ = cairn_db::stored_status::notifications::permission_filed(
            conn,
            request_id,
            Some(&job),
            now,
        )
        .await?;
        Ok(segment)
    }

    pub(crate) async fn announce(&self, orch: &Orchestrator, segment: &str) {
        let change = crate::notify::permission_request_db_change_for_id(
            &orch.db.local,
            &self.request_id,
            "insert",
        )
        .await;
        let _ = orch.services.emitter.emit("db-change", change);
        emit_permission_attention(
            orch,
            &self.run_id,
            "write",
            &self.tool_use_id,
            &self.input,
            Some(segment),
        )
        .await;
    }
}

fn answer_word(response_json: &str) -> &'static str {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(response_json) else {
        return "answered";
    };
    let field = |key: &str| value.get(key).and_then(serde_json::Value::as_str);
    match (field("behavior"), field("decision"), field("action")) {
        (Some("allow"), _, _) | (_, Some("accept" | "acceptForSession"), _) => "allow",
        (_, _, Some("accept")) => "allow",
        (Some("deny"), _, _) | (_, Some("decline" | "cancel"), _) => "deny",
        (_, _, Some("decline" | "cancel")) => "deny",
        _ => "answered",
    }
}

fn prompt_subject(tool_name: &str, tool_input: &serde_json::Value) -> String {
    tool_input
        .get("summary")
        .or_else(|| tool_input.pointer("/authority/summary"))
        .and_then(serde_json::Value::as_str)
        .map(|summary| format!("`{tool_name}`: {summary}"))
        .unwrap_or_else(|| format!("`{tool_name}`"))
}

fn unperformed_answer_notice(subject: &str, answer: &str) -> String {
    let next = match answer {
        "deny" => "Do not reissue it unless the reason it was refused has changed.",
        _ => {
            "Reissue the call if you still need it. If it asks again, the earlier answer did \
             not carry over to the new call."
        }
    };
    format!(
        "[cairn] Your permission request for {subject} was answered ({answer}), but the call \
         that asked no longer owned its continuation, so the act was not performed. {next}"
    )
}

#[doc(hidden)]
pub async fn tell_job_of_unperformed_answer(
    orch: &Orchestrator,
    run_id: &str,
    request_id: &str,
    notice: &str,
) -> String {
    match notify_unperformed_answer(orch, run_id, request_id, notice).await {
        Ok(()) => "The act was not performed; the job's next turn is told.".to_string(),
        Err(why) => {
            log::warn!("permission {request_id}: the job was not told its answer: {why}");
            format!("The act was not performed, and the job could not be told: {why}.")
        }
    }
}

async fn notify_unperformed_answer(
    orch: &Orchestrator,
    run_id: &str,
    request_id: &str,
    notice: &str,
) -> Result<(), String> {
    let job_id = orch
        .db
        .local
        .query_opt(
            "SELECT job_id FROM runs WHERE id = ?1",
            params![run_id],
            |row| row.opt_text(0),
        )
        .await
        .map_err(|error| format!("its job could not be read: {error}"))?
        .flatten()
        .ok_or_else(|| format!("run {run_id} has no owning job"))?;
    crate::execution::jobs::continue_job_or_enqueue(
        orch,
        &job_id,
        Some(notice),
        None,
        Some(request_id),
    )
    .map(|_| ())
    .map_err(|error| format!("queueing the notice failed: {error}"))
}

struct InlineChildWithdrawal {
    armed: Option<(Orchestrator, String, String, String, Option<String>)>,
}

impl Drop for InlineChildWithdrawal {
    fn drop(&mut self) {
        let Some((orch, run_id, request_id, tool_use_id, turn_id)) = self.armed.take() else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            log::warn!(
                "permission {request_id} outlived its JavaScript cell with no runtime to withdraw it"
            );
            return;
        };
        cairn_common::task::spawn_on(&runtime, async move {
            withdraw_inline_wait(
                &orch,
                &run_id,
                &request_id,
                &tool_use_id,
                turn_id.as_deref(),
                WithdrawalCause::InlineDeadline,
            )
            .await;
        });
    }
}

async fn withdraw_inline_wait(
    orch: &Orchestrator,
    run_id: &str,
    request_id: &str,
    tool_use_id: &str,
    predecessor_turn_id: Option<&str>,
    cause: WithdrawalCause,
) -> PermissionWait {
    let outcome = withdraw_permission_request(
        orch,
        run_id,
        request_id,
        tool_use_id,
        predecessor_turn_id,
        cause,
        HandBackPolicy::Resume,
    )
    .await;
    if matches!(
        outcome,
        Ok(Withdrawal::NotPending)
            | Ok(Withdrawal::Withdrawn {
                hand_back: HandBack::ProviderTurnEnded { .. },
                ..
            })
    ) {
        if let Ok(record) = get_permission_request_record(&orch.db.local, request_id).await {
            if parse_crossing_detail(&record.tool_input)
                .as_ref()
                .is_some_and(CrossingDetail::is_batch)
                && (matches!(record.status.as_str(), "allowed" | "denied")
                    || matches!(outcome, Ok(Withdrawal::Withdrawn { .. })))
            {
                return PermissionWait::Suspended;
            }
        }
    }
    match outcome {
        Ok(Withdrawal::Withdrawn { .. }) => PermissionWait::Withdrawn(cause),
        Ok(Withdrawal::NotPending) => PermissionWait::Unavailable(format!(
            "permission {request_id} was answered as its handoff closed ({})",
            cause.sentence()
        )),
        Err(error) => {
            log::warn!("failed to withdraw permission {request_id} for run {run_id}: {error}");
            PermissionWait::Unavailable(format!(
                "permission {request_id} could not be withdrawn after its handoff closed: {error}"
            ))
        }
    }
}

async fn emit_permission_attention(
    orch: &Orchestrator,
    run_id: &str,
    tool_name: &str,
    tool_use_id: &str,
    tool_input: &serde_json::Value,
    perm_segment: Option<&str>,
) {
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: Some(run_id.to_string()),
        tool: String::new(),
        payload: serde_json::Value::Null,
        tool_use_id: Some(tool_use_id.to_string()),
        origin: None,
        callback_id: None,
    };
    let Ok(ctx) = cairn_core_base::run_context::lookup_run(&orch.db.local, &request).await else {
        return;
    };
    if let (Some(issue_id), Some(issue_number), Some(node)) = (
        ctx.issue_id.as_deref(),
        ctx.issue_number,
        ctx.job_name.as_deref(),
    ) {
        let home = cairn_core_base::jobs::queries::home_uri_for_job(&orch.db.local, &ctx.job_id)
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| {
                cairn_uri::build_node_uri(
                    &ctx.project_key,
                    issue_number,
                    ctx.exec_seq.unwrap_or(1),
                    node,
                )
            });
        let detail_uri = match perm_segment {
            Some(perm) => format!("{home}/permissions/{perm}"),
            None => home,
        };
        if let Ok(issue_ctx) =
            crate::orchestrator::attention::read_issue_for_attention(&orch.db.local, issue_id).await
        {
            let issue_uri = issue_ctx.issue_uri();
            match crate::orchestrator::attention_delivery::push_to_issue_watchers(
                &orch.db.local,
                &issue_uri,
                Some(ctx.job_id.as_str()),
                &detail_uri,
                crate::orchestrator::attention_push::Wake::Wake,
                crate::orchestrator::attention_push::Boundary::Event,
                &format!("permission:{detail_uri}"),
            )
            .await
            {
                Ok(recipients) => {
                    orch.notifier.emit_change("attention_pushes");
                    for recipient in &recipients {
                        if let Err(e) = crate::messages::delivery::nudge_job_for_urgency(
                            orch,
                            recipient,
                            crate::messages::queued::DeliveryUrgency::Steer,
                        ) {
                            log::warn!("permission push wake failed: {}", e);
                        }
                    }
                }
                Err(e) => log::warn!("permission push creation failed: {}", e),
            }
            orch.emit_attention_event(crate::orchestrator::AttentionEvent {
                issue_id: issue_id.to_string(),
                issue_uri: issue_ctx.issue_uri(),
                fact: crate::orchestrator::AttentionFact::Permission {
                    detail_uri,
                    content: crate::orchestrator::attention::PermissionContent {
                        tool_name: tool_name.to_string(),
                        tool_use_id: tool_use_id.to_string(),
                        input: tool_input.clone(),
                    },
                },
                attention: issue_ctx.attention,
                status: issue_ctx.status,
                updated_at: issue_ctx.updated_at,
                route_provenance: None,
            });
        }
    } else if let Some(issue_id) = ctx.issue_id.as_deref() {
        orch.wake_for_issue(issue_id).await;
    }
}

pub fn allow_response(original_input: &serde_json::Value) -> String {
    serde_json::json!({
        "behavior": "allow",
        "updatedInput": original_input
    })
    .to_string()
}

pub fn deny_response(message: &str) -> String {
    serde_json::json!({
        "behavior": "deny",
        "message": message
    })
    .to_string()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionDecision {
    Allow,
    Deny,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionScope {
    Once,
    Session,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnswerSurface {
    ResourcePatch,
    ChannelReply,
    RemoteIntent,
    NonOperatorInvoke,
    LocalInvoke,
}

impl AnswerSurface {
    pub fn as_str(self) -> &'static str {
        match self {
            AnswerSurface::ResourcePatch => "resource_patch",
            AnswerSurface::ChannelReply => "channel_reply",
            AnswerSurface::RemoteIntent => "remote_intent",
            AnswerSurface::NonOperatorInvoke => "non_operator_invoke",
            AnswerSurface::LocalInvoke => "local_invoke",
        }
    }

    pub fn from_transport(transport: AppearanceTransport) -> Result<Self, String> {
        match transport {
            AppearanceTransport::ResourcePatch => Ok(Self::ResourcePatch),
            AppearanceTransport::ChannelReply => Ok(Self::ChannelReply),
            AppearanceTransport::RemoteIntent => Ok(Self::RemoteIntent),
            AppearanceTransport::NonOperatorInvoke => Ok(Self::NonOperatorInvoke),
            AppearanceTransport::LocalInvoke => Ok(Self::LocalInvoke),
            AppearanceTransport::CompanionApp
            | AppearanceTransport::AuthenticatedOperator
            | AppearanceTransport::AuthenticatedDesktop => Err(format!(
                "cannot reconstruct {transport:?} permission authority without verified operator approval"
            )),
            AppearanceTransport::Ingress => {
                Err("an ingress delivery never answers a permission".to_string())
            }
            AppearanceTransport::StandingServiceRelay => {
                Err("a standing service callback never answers a permission".to_string())
            }
            AppearanceTransport::HostRoot => {
                Err("root on the orchestrator's machine never answers a permission".to_string())
            }
            AppearanceTransport::ServedApi => {
                Err("a served-API request never answers a permission".to_string())
            }
            AppearanceTransport::RemoteClient => {
                Err("an enrolled remote GUI device does not answer permission requests".to_string())
            }
        }
    }
}

impl From<AnswerSurface> for AppearanceTransport {
    fn from(value: AnswerSurface) -> Self {
        match value {
            AnswerSurface::ResourcePatch => Self::ResourcePatch,
            AnswerSurface::ChannelReply => Self::ChannelReply,
            AnswerSurface::RemoteIntent => Self::RemoteIntent,
            AnswerSurface::NonOperatorInvoke => Self::NonOperatorInvoke,
            AnswerSurface::LocalInvoke => Self::LocalInvoke,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperatorTransport {
    AuthenticatedOperator,
    AuthenticatedDesktop,
}

impl OperatorTransport {
    pub fn as_str(self) -> &'static str {
        match self {
            OperatorTransport::AuthenticatedOperator => "authenticated_operator",
            OperatorTransport::AuthenticatedDesktop => "authenticated_desktop",
        }
    }

    pub fn issuer(self) -> &'static str {
        match self {
            OperatorTransport::AuthenticatedOperator | OperatorTransport::AuthenticatedDesktop => {
                OPERATOR_PROMPT_ISSUER
            }
        }
    }
}

impl From<OperatorTransport> for AppearanceTransport {
    fn from(value: OperatorTransport) -> Self {
        match value {
            OperatorTransport::AuthenticatedOperator => Self::AuthenticatedOperator,
            OperatorTransport::AuthenticatedDesktop => Self::AuthenticatedDesktop,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperatorApproval {
    actor: PrincipalRef,
    appearance: AppearanceSnapshot,
}

impl OperatorApproval {
    pub fn authenticated(
        actor: PrincipalRef,
        appearance: AppearanceSnapshot,
    ) -> Result<Self, String> {
        actor
            .validate_at(PrincipalPosition::DecisionActor)
            .map_err(|error| error.to_string())?;
        appearance.validate().map_err(|error| error.to_string())?;
        if appearance.principal() != &actor {
            return Err("the approval actor must equal the appearance principal".to_string());
        }
        Ok(Self { actor, appearance })
    }

    pub fn actor(&self) -> &PrincipalRef {
        &self.actor
    }
    pub fn appearance(&self) -> &AppearanceSnapshot {
        &self.appearance
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Answerer {
    Operator(Box<OperatorApproval>),
    Surface(AnswerSurface),
}

pub const OPERATOR_PROMPT_ISSUER: &str = "operator_prompt";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PermissionAnswer {
    pub decision: PermissionDecision,
    pub scope: PermissionScope,
    pub lifetime: Option<AuthorityLifetimeKind>,
    pub expires_at: Option<i64>,
    answerer: Answerer,
    authenticated_appearance: Option<(PrincipalRef, AppearanceSnapshot)>,
    provenance_actor: Option<String>,
    provenance_provider: Option<String>,
    provenance_conversation: Option<String>,
    provenance_resolution_id: Option<String>,
    allow_all: bool,
    note: Option<String>,
}

impl PermissionAnswer {
    pub fn allow_all(approval: OperatorApproval) -> Self {
        let mut answer = Self::from_operator(PermissionDecision::Allow, approval);
        answer.allow_all = true;
        answer
    }

    pub fn from_operator(decision: PermissionDecision, approval: OperatorApproval) -> Self {
        Self {
            decision,
            scope: PermissionScope::Once,
            lifetime: None,
            expires_at: None,
            answerer: Answerer::Operator(Box::new(approval)),
            allow_all: false,
            note: None,
            authenticated_appearance: None,
            provenance_actor: None,
            provenance_provider: None,
            provenance_conversation: None,
            provenance_resolution_id: None,
        }
    }

    pub fn from_surface(decision: PermissionDecision, surface: AnswerSurface) -> Self {
        Self {
            decision,
            scope: PermissionScope::Once,
            lifetime: None,
            expires_at: None,
            answerer: Answerer::Surface(surface),
            allow_all: false,
            note: None,
            authenticated_appearance: None,
            provenance_actor: None,
            provenance_provider: None,
            provenance_conversation: None,
            provenance_resolution_id: None,
        }
    }

    pub fn with_actor(mut self, actor: impl Into<String>) -> Self {
        self.provenance_actor = Some(actor.into());
        self
    }

    pub fn with_note(mut self, note: impl Into<String>) -> Self {
        self.note = Some(note.into());
        self
    }

    pub fn with_channel(
        mut self,
        provider: impl Into<String>,
        conversation: impl Into<String>,
    ) -> Self {
        self.provenance_provider = Some(provider.into());
        self.provenance_conversation = Some(conversation.into());
        self
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn channel_provenance(&self) -> (Option<&str>, Option<&str>) {
        (
            self.provenance_provider.as_deref(),
            self.provenance_conversation.as_deref(),
        )
    }

    pub fn resolution_provenance(
        &self,
    ) -> Result<(String, AppearanceTransport, String, Option<String>), String> {
        let transport: AppearanceTransport = match &self.answerer {
            Answerer::Operator(approval) => approval.appearance().evidence().transport,
            Answerer::Surface(surface) => (*surface).into(),
        };
        let surface = serde_json::to_string(&transport)
            .map_err(|error| error.to_string())?
            .trim_matches('"')
            .to_string();
        let actor = self
            .decision_attribution()
            .map(|(actor, _)| serde_json::to_string(actor).map_err(|error| error.to_string()))
            .transpose()?
            .or_else(|| self.provenance_actor.clone());
        if matches!(
            transport,
            AppearanceTransport::ChannelReply | AppearanceTransport::ResourcePatch
        ) && actor.as_deref().is_none_or(|value| value.trim().is_empty())
        {
            return Err(format!(
                "{surface} resolution requires an authenticated actor"
            ));
        }
        Ok((
            self.provenance_resolution_id
                .clone()
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
            transport,
            surface,
            actor,
        ))
    }

    pub fn with_authenticated_appearance(
        mut self,
        actor: PrincipalRef,
        appearance: AppearanceSnapshot,
    ) -> Result<Self, String> {
        actor
            .validate_at(PrincipalPosition::DecisionActor)
            .map_err(|error| error.to_string())?;
        appearance.validate().map_err(|error| error.to_string())?;
        if appearance.principal() != &actor {
            return Err("the answer actor must equal the appearance principal".to_string());
        }
        self.authenticated_appearance = Some((actor, appearance));
        Ok(self)
    }

    pub fn with_containment_scope(mut self, scope: PermissionScope) -> Self {
        self.scope = scope;
        self
    }

    pub fn with_lifetime(mut self, lifetime: Option<AuthorityLifetimeKind>) -> Self {
        self.lifetime = lifetime;
        self
    }

    pub fn with_expiry(mut self, expires_at: Option<i64>) -> Self {
        self.expires_at = expires_at;
        self
    }

    pub fn operator_approval(&self) -> Option<&OperatorApproval> {
        match &self.answerer {
            Answerer::Operator(approval) => Some(approval),
            Answerer::Surface(_) => None,
        }
    }

    pub fn issuer(&self) -> &'static str {
        match &self.answerer {
            Answerer::Operator(_) => OPERATOR_PROMPT_ISSUER,
            Answerer::Surface(surface) => surface.as_str(),
        }
    }

    pub fn decision_attribution(&self) -> Option<(&PrincipalRef, &AppearanceSnapshot)> {
        match &self.answerer {
            Answerer::Operator(approval) => Some((approval.actor(), approval.appearance())),
            Answerer::Surface(_) => self
                .authenticated_appearance
                .as_ref()
                .map(|(actor, appearance)| (actor, appearance)),
        }
    }

    fn grant_lifetime(&self) -> AuthorityLifetimeKind {
        self.lifetime.unwrap_or(AuthorityLifetimeKind::Once)
    }
}

#[derive(Debug)]
pub struct ResolveOutcome {
    pub duplicate: bool,
    pub issue_id: Option<String>,
    pub withdrawn: Option<String>,
    pub prior: Option<PriorAnswer>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PriorAnswer {
    pub answer: String,
    pub answered_by: String,
    pub applied: bool,
}

impl PriorAnswer {
    fn from_winner(winner: &crate::authorization::ask_resolution::AskResolution) -> Self {
        let answered_by = match stored_winner_transport(winner) {
            Some(transport) => answerer_label(
                transport,
                non_empty(&winner.winner_actor),
                non_empty(&winner.winner_provider),
            ),
            None => format!("an answerer recorded as '{}'", winner.winner_surface),
        };
        Self {
            answer: winner.answer.clone(),
            answered_by,
            applied: winner.domain_resolved,
        }
    }

    pub fn receipt(&self, segment: &str) -> String {
        let decision = match self.answer.as_str() {
            "allow_session" => "allow for this session",
            other => other,
        };
        let pending = if self.applied {
            ""
        } else {
            ", and is still being applied"
        };
        format!(
            "Permission {segment} was already answered: {decision}, by {}{pending}. This answer \
             was not recorded.",
            self.answered_by
        )
    }
}

fn non_empty(value: &str) -> Option<&str> {
    let value = value.trim();
    (!value.is_empty()).then_some(value)
}

fn stored_winner_transport(
    winner: &crate::authorization::ask_resolution::AskResolution,
) -> Option<AppearanceTransport> {
    serde_json::from_value(serde_json::Value::String(winner.winner_surface.clone())).ok()
}

pub fn is_operator_transport(transport: AppearanceTransport) -> bool {
    matches!(
        transport,
        AppearanceTransport::AuthenticatedOperator
            | AppearanceTransport::AuthenticatedDesktop
            | AppearanceTransport::CompanionApp
    )
}

fn winner_settled_for_a_later_answer(
    winner: &crate::authorization::ask_resolution::AskResolution,
) -> bool {
    winner.domain_resolved
        || stored_winner_transport(winner).is_some_and(|transport| {
            is_operator_transport(transport) || transport == AppearanceTransport::RemoteClient
        })
}

pub use crate::authorization::handoff::answerer_label;

pub(crate) const DENIED_BY_KEY: &str = "deniedBy";

#[doc(hidden)]
pub fn denial_text(subject: &str, response_json: &str) -> String {
    fn field<'a>(response: Option<&'a serde_json::Value>, key: &str) -> Option<&'a str> {
        response?
            .get(key)?
            .as_str()
            .map(str::trim)
            .filter(|value| !value.is_empty())
    }
    let response = serde_json::from_str::<serde_json::Value>(response_json).ok();
    let denier = field(response.as_ref(), DENIED_BY_KEY);
    let mut text = match denier {
        Some(denier) => format!("Denied by {denier}: {subject}"),
        None => format!("Denied: {subject}"),
    };
    if let Some(message) = field(response.as_ref(), "message") {
        match denier {
            Some(denier) => text.push_str(&format!("\nMessage from {denier}: {message}")),
            None => text.push_str(&format!("\nMessage: {message}")),
        }
    }
    text
}

#[derive(Debug, Clone)]
pub struct PermissionRequestRecord {
    pub id: String,
    pub run_id: String,
    pub tool_use_id: String,
    pub tool_name: String,
    pub tool_input: String,
    pub status: String,
    pub response: Option<String>,
    #[doc(hidden)]
    pub created_at: i64,
}

impl PermissionRequestRecord {
    fn from_row(row: &cairn_db::turso::Row) -> DbResult<Self> {
        Ok(Self {
            id: row.text(0)?,
            run_id: row.text(1)?,
            tool_use_id: row.text(2)?,
            tool_name: row.text(3)?,
            tool_input: row.text(4)?,
            status: row.text(5)?,
            response: row.opt_text(6)?,
            created_at: row.i64(7)?,
        })
    }
}

#[derive(Debug, Clone, serde::Deserialize)]
#[doc(hidden)]
pub struct CrossingDetail {
    kind: String,
    verb: String,
    descriptor: String,
    summary: String,
    request: McpCallbackRequest,
    #[serde(default)]
    verified_read_run: Option<String>,
    #[serde(default)]
    item_stream_id: Option<String>,
    #[serde(default)]
    #[doc(hidden)]
    pub call_notes: Vec<String>,
    #[serde(default)]
    origin: Option<String>,
}

#[doc(hidden)]
pub fn parse_crossing_detail(tool_input: &str) -> Option<CrossingDetail> {
    serde_json::from_str::<CrossingDetail>(tool_input).ok()
}

enum Approval<'a> {
    Authority,
    ToolPrompt,
    NoPath(&'a CrossingDetail),
    SensitiveRead,
    CairnState(std::path::PathBuf),
    Delegable(&'a CrossingDetail),
}

fn classify_approval<'a>(
    is_authority: bool,
    crossing: Option<&'a CrossingDetail>,
    deny_read: &[std::path::PathBuf],
) -> Approval<'a> {
    if is_authority {
        return Approval::Authority;
    }
    let Some(detail) = crossing else {
        return Approval::ToolPrompt;
    };
    if detail.names_no_path() {
        Approval::NoPath(detail)
    } else if detail.opens_sensitive_read(deny_read) {
        Approval::SensitiveRead
    } else if let Some(state) = detail.cairn_state_reached() {
        Approval::CairnState(state)
    } else {
        Approval::Delegable(detail)
    }
}

pub fn operator_only_approval_notice(
    tool_input: &str,
    deny_read: &[std::path::PathBuf],
) -> Option<&'static str> {
    let authority = super::authority_prompt::parse_authority_detail(tool_input);
    let crossing = parse_crossing_detail(tool_input);
    (!matches!(
        classify_approval(authority.is_some(), crossing.as_ref(), deny_read),
        Approval::Delegable(_)
    ))
    .then_some("Only the operator can allow this request. An authorized parent can deny it and include a reason or workaround.")
}

#[cfg(test)]
pub(crate) fn parses_as_crossing(tool_input: &str) -> Option<String> {
    parse_crossing_detail(tool_input).map(|detail| detail.descriptor)
}

impl CrossingDetail {
    #[cfg(any(test, feature = "test-utils"))]
    pub fn replay_request_for_test(&self, run_id: &str) -> McpCallbackRequest {
        self.replay_request(run_id)
    }

    pub(super) fn replay_request(&self, run_id: &str) -> McpCallbackRequest {
        let mut request = self.request.clone();
        if matches!(self.verb.as_str(), "read" | "read_batch")
            && self.verified_read_run.as_deref() == Some(run_id)
            && request.run_id.as_deref() == Some(run_id)
        {
            let _ = cairn_core_base::callback_binding::bind_request_to_run(&mut request, run_id);
        }
        request
    }

    fn is_batch(&self) -> bool {
        self.verb == "run" && !self.is_terminal_origin()
    }

    fn is_terminal_origin(&self) -> bool {
        self.origin.as_deref() == Some("terminal")
    }

    fn names_no_path(&self) -> bool {
        !crate::authorization::fence::tag_is_path_scoped(&self.kind)
    }

    #[doc(hidden)]
    pub fn session_key(&self) -> Option<&str> {
        (!self.names_no_path()).then_some(self.descriptor.as_str())
    }

    fn opens_sensitive_read(&self, deny_read: &[std::path::PathBuf]) -> bool {
        use crate::authorization::fence::{descriptor_grant, CrossingKind};
        self.kind == CrossingKind::SensitiveHostRead.tag()
            || descriptor_grant(&self.descriptor).is_some_and(|(path, _)| {
                deny_read
                    .iter()
                    .any(|denied| cairn_core_base::services::sandbox::paths_overlap(&path, denied))
            })
    }

    fn cairn_state_reached(&self) -> Option<std::path::PathBuf> {
        crate::authorization::fence::descriptor_grant(&self.descriptor)
            .and_then(|(path, _)| cairn_core_base::services::sandbox::cairn_state_reached_by(&path))
    }
}

#[derive(Debug)]
pub struct PermissionResponseResume {
    pub run_id: String,
    pub session_id: Option<String>,
    pub issue_id: Option<String>,
    pub predecessor_turn_id: Option<String>,
    pub successor: Option<HostWaitSuccessor>,
    pub job_id: Option<String>,
    pub duplicate: bool,
    pub withdrawn_notice: Option<String>,
}

impl PermissionResponseResume {
    pub fn successor_turn_id(&self) -> Option<&str> {
        match self.successor.as_ref() {
            Some(HostWaitSuccessor::Successor { turn_id, .. }) => Some(turn_id),
            _ => None,
        }
    }
}

pub(crate) struct AllowAllPlan {
    execution_id: String,
    agent_id: String,
    snapshot_json: String,
}

async fn plan_allow_all(
    db: &LocalDb,
    request_id: &str,
    record: &PermissionRequestRecord,
) -> Result<AllowAllPlan, String> {
    if super::authority_prompt::parse_authority_detail(&record.tool_input).is_some() {
        return Err(
            "'Allow all' turns off this agent's containment fence, which is a different \
             decision from the authority this prompt is asking about. Approve the request \
             itself with a lifetime instead; a standing approval is listable and revocable \
             where a fence flip is neither."
                .to_string(),
        );
    }
    let target = load_permission_snapshot_target(db, request_id).await?;
    let Some(mut snapshot) = target.snapshot else {
        return Err("Execution has no snapshot".to_string());
    };
    let agent = snapshot.agents.get_mut(&target.agent_id).ok_or_else(|| {
        format!(
            "Agent '{}' not found in execution snapshot",
            target.agent_id
        )
    })?;
    agent.fence = Some(Fence::Allow);
    Ok(AllowAllPlan {
        snapshot_json: snapshot.to_json()?,
        execution_id: target.execution_id,
        agent_id: target.agent_id,
    })
}

async fn apply_allow_all(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    plan: &AllowAllPlan,
    approval: &OperatorApproval,
) {
    // WHY: a fence flip is neither journaled nor revocable, so this log line is its only record; it
    // names only the verified operator and transport.
    log::info!(
        "permission {request_id}: operator {} ({}) turned off agent '{}' containment fence for execution {}",
        serde_json::to_string(approval.actor()).unwrap_or_else(|_| "<invalid actor>".to_string()),
        serde_json::to_string(&approval.appearance().evidence().transport)
            .unwrap_or_else(|_| "<invalid transport>".to_string()),
        plan.agent_id,
        plan.execution_id,
    );
    // WHY: live processes are host-local, but the job-session lookup reads the owning database.
    propagate_fence_allow_to_processes(orch, db, &plan.execution_id, &plan.agent_id).await;
    let change = crate::notify::execution_db_change_for_id(db, &plan.execution_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", change);
}

fn withdrawn_reply(response: Option<&str>, allow_all: bool) -> String {
    with_allow_all_note(withdrawn_notice(withdrawn_cause(response)), allow_all)
}

fn with_allow_all_note(notice: String, allow_all: bool) -> String {
    if allow_all {
        format!(
            "{notice} 'Allow all' was not applied either: this agent's containment fence is unchanged."
        )
    } else {
        notice
    }
}

struct PermissionSnapshotTarget {
    execution_id: String,
    job_id: String,
    agent_id: String,
    snapshot: Option<ExecutionSnapshot>,
}

async fn load_permission_snapshot_target(
    db: &LocalDb,
    request_id: &str,
) -> Result<PermissionSnapshotTarget, String> {
    let request_id = request_id.to_string();
    db.read(|conn| {
        let request_id = request_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "
                    SELECT j.execution_id, j.agent_config_id, e.snapshot, j.id
                    FROM permission_requests pr
                    JOIN runs r ON pr.run_id = r.id
                    JOIN jobs j ON COALESCE(pr.job_id, r.job_id) = j.id
                    JOIN executions e ON j.execution_id = e.id
                    WHERE pr.id = ?1
                    LIMIT 1
                    ",
                    params![request_id.as_str()],
                )
                .await?;
            let row = rows
                .next()
                .await?
                .ok_or_else(|| DbError::Row(format!("job not found for request: {request_id}")))?;
            let execution_id = row.text(0)?;
            let agent_id = row
                .opt_text(1)?
                .ok_or_else(|| DbError::Row("Job has no agent_config_id".to_string()))?;
            let snapshot = row
                .opt_text(2)?
                .map(|json| crate::config::snapshot_migrate::load(&json))
                .transpose()
                .map_err(DbError::Row)?;
            Ok(PermissionSnapshotTarget {
                execution_id,
                job_id: row.text(3)?,
                agent_id,
                snapshot,
            })
        })
    })
    .await
    .map_err(|e| format!("Failed to load permission snapshot target: {e}"))
}

async fn propagate_fence_allow_to_processes(
    orch: &Orchestrator,
    db: &LocalDb,
    execution_id: &str,
    agent_id: &str,
) {
    let rows = match load_agent_job_sessions(db, execution_id, agent_id).await {
        Ok(rows) => rows,
        Err(e) => {
            log::warn!("Failed to query jobs for fence allow propagation: {e}");
            return;
        }
    };

    let perms = AgentPermissions::new(Fence::Allow);
    let mode = perms.to_legacy_str();
    for (job_id, session_id) in rows {
        let Some(session_id) = session_id else {
            continue;
        };
        let Some(run_id) = orch.process_state.find_process_by_session(&session_id) else {
            continue;
        };
        if let Err(e) = stdin::send_set_permission_mode(&orch.process_state, &run_id, mode) {
            log::warn!(
                "Failed to propagate allow fence to job {}: {}",
                &job_id[..job_id.len().min(8)],
                e
            );
        }
    }
}

async fn load_agent_job_sessions(
    db: &LocalDb,
    execution_id: &str,
    agent_id: &str,
) -> Result<Vec<(String, Option<String>)>, String> {
    let execution_id = execution_id.to_string();
    let agent_id = agent_id.to_string();
    db.read(|conn| {
        let execution_id = execution_id.clone();
        let agent_id = agent_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, current_session_id
                     FROM jobs
                     WHERE execution_id = ?1
                       AND agent_config_id = ?2
                       AND status NOT IN ('complete', 'failed')",
                    params![execution_id.as_str(), agent_id.as_str()],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push((row.text(0)?, row.opt_text(1)?));
            }
            Ok(out)
        })
    })
    .await
    .map_err(|e| format!("Failed to load active job sessions: {e}"))
}

pub async fn resolve_permission_request(
    orch: &Orchestrator,
    request_id: &str,
    answer: PermissionAnswer,
) -> Result<ResolveOutcome, String> {
    resolve_permission_request_impl(orch, request_id, answer, true).await
}

#[doc(hidden)]
pub async fn resolve_permission_request_domain(
    orch: &Orchestrator,
    request_id: &str,
    answer: PermissionAnswer,
) -> Result<ResolveOutcome, String> {
    resolve_permission_request_impl(orch, request_id, answer, false).await
}

async fn resolve_permission_request_impl(
    orch: &Orchestrator,
    request_id: &str,
    answer: PermissionAnswer,
    use_gate: bool,
) -> Result<ResolveOutcome, String> {
    let (resolution_id, resolution_transport, resolution_surface, resolution_actor) =
        answer.resolution_provenance()?;
    let resolution_provider = answer.provenance_provider.clone();
    let resolution_conversation = answer.provenance_conversation.clone();
    let decision = answer.decision;
    let scope = answer.scope;
    let now = chrono::Utc::now().timestamp() as i32;
    // WHY: a team execution's request, run, turn and issue rows live wholly in its synced replica,
    // so the owning database is resolved once, failing closed.
    let owning_db =
        cairn_core_base::routing::owning_db_for_permission_request(&orch.db, request_id)
            .await
            .map_err(|e| format!("Permission request not found: {}", e))?;
    let record = get_permission_request_record(&owning_db, request_id)
        .await
        .map_err(|e| format!("Permission request not found: {}", e))?;

    if record.status == "withdrawn" && !test_hooks::early_withdrawn_read_misses() {
        return Ok(ResolveOutcome {
            duplicate: false,
            issue_id: None,
            withdrawn: Some(withdrawn_reply(
                record.response.as_deref(),
                answer.allow_all,
            )),
            prior: None,
        });
    }

    answer_authorization::authorize(orch, &owning_db, &record, &answer, false).await?;

    if answer.allow_all
        && (answer.operator_approval().is_none()
            || !matches!(answer.decision, PermissionDecision::Allow))
    {
        return Err(format!(
            "{OPERATOR_PENDING_REFUSAL} 'Allow all' turns off this agent's containment fence, \
             which only an operator can do. The request is still pending."
        ));
    }

    let crossing = parse_crossing_detail(&record.tool_input);
    let authority = super::authority_prompt::parse_authority_detail(&record.tool_input);

    if matches!(decision, PermissionDecision::Allow) && answer.operator_approval().is_none() {
        match classify_approval(
            authority.is_some(),
            crossing.as_ref(),
            &orch.sandbox_deny_read(),
        ) {
            Approval::Authority => {
                let detail = authority
                    .as_ref()
                    .expect("classified as an authority prompt");
                journal_permission_authority_refusal(orch, &record, detail, &answer).await;
                return Err(format!(
                    "{OPERATOR_PENDING_REFUSAL} allowing this request mints a workspace authority \
                 grant, which only an authenticated operator can do. This answer came from '{}', \
                 which may deny or cancel the request but cannot approve it. The request is still \
                 pending for the operator (scope: {}).",
                    answer.issuer(),
                    detail.scope_shorthand(),
                ));
            }
            Approval::NoPath(detail) => {
                return Err(format!(
                    "{OPERATOR_PENDING_REFUSAL} this prompt names no host path to widen -- either the \
                 sandbox blocked a command without reporting which path it touched, or the \
                 prompt was recorded by a \
                 build whose crossing kind ('{}') this one does not recognize. Nothing runs with \
                 no sandbox at all on an approval, so there is no bounded effect here for this \
                 answer to approve, and only an operator may allow it. This answer came from \
                 '{}', which may deny it, or allow a path-scoped crossing. The request is still \
                 pending for the operator.",
                    detail.kind,
                    answer.issuer(),
                ));
            }
            Approval::SensitiveRead => {
                return Err(format!(
                    "{OPERATOR_PENDING_REFUSAL} this crossing opens a path on the sensitive-read \
                 denylist, which holds credential stores and private keys, so only an operator \
                 may allow it. This answer came from '{}', which may deny it. The request is \
                 still pending for the operator.",
                    answer.issuer(),
                ));
            }
            Approval::CairnState(state) => {
                return Err(format!(
                    "{OPERATOR_PENDING_REFUSAL} this crossing reaches {}, which is Cairn's own \
                     state: its settings, databases and credentials, or the cells other work runs \
                     in, so only an operator may allow it. This answer came from '{}', which may \
                     deny it. The request is still pending for the operator.",
                    state.display(),
                    answer.issuer(),
                ));
            }
            Approval::ToolPrompt | Approval::Delegable(_) => {}
        }
    }

    answer_authorization::authorize(orch, &owning_db, &record, &answer, true).await?;

    let status = match decision {
        PermissionDecision::Allow => "allowed",
        PermissionDecision::Deny => "denied",
    };
    // WHY: a winning answer can be recovered after process loss, so session scope persists in the
    // claim or a recovered allow narrows to once.
    let behavior = match (decision, scope) {
        (PermissionDecision::Deny, _) => "deny",
        (PermissionDecision::Allow, PermissionScope::Once) => "allow",
        (PermissionDecision::Allow, PermissionScope::Session) => "allow_session",
    };

    if use_gate {
        let claim = crate::authorization::ask_resolution::claim_ask_resolution(
            &owning_db,
            request_id,
            behavior,
            resolution_transport,
            answer.provenance_provider.as_deref(),
            answer.provenance_conversation.as_deref(),
            resolution_actor.as_deref(),
            "permission",
            request_id,
            chrono::Utc::now().timestamp_millis(),
        )
        .await?;
        let (won, winner) = match claim {
            crate::authorization::ask_resolution::AskClaim::Won(winner) => (true, winner),
            crate::authorization::ask_resolution::AskClaim::Existing(winner) => (false, winner),
        };
        let same_actor = winner.won_by(resolution_actor.as_deref().unwrap_or_default());
        let answered_by_this_caller =
            won || (winner.winner_surface == resolution_surface && same_actor);
        if !answered_by_this_caller && winner_settled_for_a_later_answer(&winner) {
            return Ok(ResolveOutcome {
                duplicate: true,
                issue_id: None,
                withdrawn: None,
                prior: Some(PriorAnswer::from_winner(&winner)),
            });
        }
        let prior = (!answered_by_this_caller || winner.answer != behavior)
            .then(|| PriorAnswer::from_winner(&winner));
        let caller_note = answer.note.clone();
        let (winning_decision, winning_scope) = stored_permission_choice(&winner.answer)?;
        let mut winning_answer = match recovered_permission_answer(winning_decision, &winner) {
            Ok(answer) => answer.with_containment_scope(winning_scope),
            Err(_error)
                if matches!(
                    resolution_transport,
                    AppearanceTransport::AuthenticatedOperator
                        | AppearanceTransport::AuthenticatedDesktop
                        | AppearanceTransport::RemoteClient
                ) && answer.operator_approval().is_some()
                    && winner.winner_surface == resolution_surface
                    && same_actor =>
            {
                answer
            }
            Err(error) => return Err(error),
        };
        winning_answer.decision = winning_decision;
        winning_answer.provenance_resolution_id = Some(winner.resolution_id.clone());
        winning_answer.note = if answered_by_this_caller {
            caller_note
        } else {
            None
        };
        let now = chrono::Utc::now().timestamp_millis();
        let Some(lease) = crate::authorization::ask_resolution::try_lease_ask_action(
            &owning_db, request_id, now, 60_000,
        )
        .await?
        else {
            return Ok(ResolveOutcome {
                duplicate: true,
                issue_id: None,
                withdrawn: None,
                prior,
            });
        };
        let result = Box::pin(resolve_permission_request_impl(
            orch,
            request_id,
            winning_answer,
            false,
        ))
        .await;
        return match result {
            Ok(outcome) => {
                crate::authorization::ask_resolution::finalize_ask_resolution(
                    &owning_db,
                    request_id,
                    chrono::Utc::now().timestamp_millis(),
                )
                .await?;
                let prior = prior.map(|prior| PriorAnswer {
                    applied: true,
                    ..prior
                });
                Ok(ResolveOutcome { prior, ..outcome })
            }
            Err(error) => {
                crate::authorization::ask_resolution::record_ask_action_failure(
                    &owning_db,
                    &lease,
                    &error,
                    chrono::Utc::now().timestamp_millis(),
                )
                .await?;
                Err(error)
            }
        };
    }

    let structured = crossing.is_some() || authority.is_some();
    let answered_by = answerer_label(
        resolution_transport,
        resolution_actor.as_deref(),
        resolution_provider.as_deref(),
    );
    let mut response_json = build_permission_response_json(
        &record,
        behavior,
        structured,
        &answered_by,
        answer.note.as_deref(),
    );
    if authority
        .as_ref()
        .is_some_and(|detail| detail.queue_move_ask)
    {
        let mut response: serde_json::Value =
            serde_json::from_str(&response_json).map_err(|error| error.to_string())?;
        response["queueMoveOutcome"] = format!(
            "The operator answered your queue move request ({behavior}), but its final move outcome could not be confirmed. Read the queue before retrying."
        ).into();
        response_json = response.to_string();
    }

    let allow_all_plan = if answer.allow_all {
        Some(plan_allow_all(&owning_db, request_id, &record).await?)
    } else {
        None
    };

    let receipt = cairn_db::models::ResolutionReceipt {
        id: Some(resolution_id.clone()),
        surface: resolution_surface.clone(),
        provider: resolution_provider.clone(),
        conversation: resolution_conversation.clone(),
        actor: resolution_actor.clone(),
        resolved_at: i64::from(now) * 1000,
    };
    let mut resume = record_permission_response_with(
        &owning_db,
        request_id,
        status,
        &response_json,
        now,
        allow_all_plan
            .as_ref()
            .map(|plan| (plan.execution_id.clone(), plan.snapshot_json.clone())),
        Some(receipt.clone()),
    )
    .await
    .map_err(|e| e.to_string())?;

    if let Some(notice) = resume.withdrawn_notice.take() {
        return Ok(ResolveOutcome {
            duplicate: false,
            issue_id: None,
            withdrawn: Some(with_allow_all_note(notice, answer.allow_all)),
            prior: None,
        });
    }

    if let (Some(plan), false) = (allow_all_plan.as_ref(), resume.duplicate) {
        if let Some(approval) = answer.operator_approval() {
            apply_allow_all(orch, &owning_db, request_id, plan, approval).await;
        }
    }

    if !resume.duplicate && matches!(decision, PermissionDecision::Deny) {
        if let Some(detail) = authority.as_ref() {
            journal_permission_authority_refusal(orch, &record, detail, &answer).await;
        }
    }

    // WHY: mint before any resume, since the re-dispatched verb re-checks against the grant on
    // disk. Guarded on `duplicate` because duplicate answers are an ordinary race, and each
    // standing grant minted again is separately revocable.
    let mut mint_failure: Option<String> = None;
    let mut holder_drift: Option<String> = None;
    if let Some(detail) = authority.as_ref() {
        if matches!(decision, PermissionDecision::Allow) && !resume.duplicate {
            match mint_authority_grant(orch, &record, detail, &answer, &resume).await {
                Ok(()) => {}
                Err(error) if error == super::authority_prompt::HOLDER_DRIFT_REFUSAL => {
                    log::info!("permission {request_id}: {error}");
                    holder_drift = Some(error);
                }
                Err(error) => {
                    log::warn!(
                        "permission {request_id}: could not record the authority grant: {error}"
                    );
                    mint_failure = Some(error);
                }
            }
        }
    }

    if let Some(detail) = authority.as_ref().filter(|detail| detail.queue_move_ask) {
        let notice = if !resume.duplicate {
            let mut notice = if let Some(error) = mint_failure.as_deref() {
                format!("Queue move approval could not take effect: {error}. No move was applied.")
            } else if matches!(decision, PermissionDecision::Allow) {
                match apply_approved_queue_move(orch, detail, record.created_at).await {
                    Ok(position) => {
                        if let Some(thread) = detail
                            .queue_move_owner
                            .as_ref()
                            .and_then(|owner| owner.thread_id.as_deref())
                        {
                            let move_facts = detail.authority.facts.queue_move.as_ref();
                            let line = format!(
                                "Queue: {} moved your entry {} to position {position} with the operator's single-use approval.",
                                move_facts.map_or("another thread", |m| m.asking_thread.as_str()),
                                move_facts.map_or("an entry", |m| m.issue_ref.as_str()),
                            );
                            tell_queue_move_owner(orch, thread, &line, request_id).await;
                        }
                        format!("Queue move approved: the entry is now at position {position}.")
                    }
                    Err(error) => format!("Queue move approved but not applied: {error}"),
                }
            } else {
                let location = queue_move_location(orch, detail).await;
                format!("Queue move refused. {location}")
            };
            if matches!(decision, PermissionDecision::Allow)
                && mint_failure.is_none()
                && answer.grant_lifetime() != AuthorityLifetimeKind::Once
            {
                notice
                    .push_str(" The answer approved this move once; no lasting grant was issued.");
            }
            let mut stored: serde_json::Value =
                serde_json::from_str(&response_json).map_err(|e| e.to_string())?;
            stored["queueMoveOutcome"] = notice.clone().into();
            owning_db
                .execute(
                    "UPDATE permission_requests SET response=?2 WHERE id=?1",
                    params![request_id, stored.to_string()],
                )
                .await
                .map_err(|e| e.to_string())?;
            Some(notice)
        } else {
            record
                .response
                .as_deref()
                .and_then(|response| serde_json::from_str::<serde_json::Value>(response).ok())
                .and_then(|response| response["queueMoveOutcome"].as_str().map(str::to_owned))
        };
        if let Some(notice) = notice {
            notify_unperformed_answer(orch, &resume.run_id, request_id, &notice).await?;
        }
        let change =
            crate::notify::permission_request_db_change_for_id(&owning_db, request_id, "update")
                .await;
        let _ = orch.services.emitter.emit("db-change", change);
        return Ok(ResolveOutcome {
            duplicate: resume.duplicate,
            issue_id: resume.issue_id,
            withdrawn: None,
            prior: None,
        });
    }

    let batch_crossing = crossing.as_ref().is_some_and(CrossingDetail::is_batch);
    let finalized_json = match (mint_failure.as_deref(), holder_drift.as_deref()) {
        (Some(error), _) => with_grant_error(&response_json, error),
        (None, Some(note)) => with_holder_drift(&response_json, note),
        (None, None) => response_json.clone(),
    };
    let call_key = (authority.is_some() && !batch_crossing)
        .then(|| call_waiter_key(&record.run_id, &record.tool_use_id))
        .flatten();
    // WHY: snapshot before broadcasting: a woken inline waiter leaves AwaitingHost while this
    // resolver runs, which would read as a durable suspend and resume the permission twice.
    let inline_waiter_was_present = if batch_crossing {
        let session_grant = if matches!(decision, PermissionDecision::Allow)
            && matches!(scope, PermissionScope::Session)
        {
            resume.session_id.clone().zip(
                crossing
                    .as_ref()
                    .and_then(CrossingDetail::session_key)
                    .map(str::to_owned),
            )
        } else {
            None
        };
        !resume.duplicate
            && orch.permission_waiters.deliver(
                request_id,
                InlinePermissionAnswer {
                    response: response_json.clone(),
                    session_grant,
                },
            )
    } else if let Some(key) = call_key.as_deref() {
        !resume.duplicate
            && orch
                .permission_waiters
                .deliver(key, finalized_json.clone().into())
    } else {
        orch.process_state
            .is_awaiting_host(&resume.run_id, resume.predecessor_turn_id.as_deref())
    };
    let should_resume =
        should_resume_permission_response(crossing.as_ref(), &resume, inline_waiter_was_present);
    let batch_owned = batch_crossing && (inline_waiter_was_present || should_resume);

    if authority.is_none()
        && !batch_owned
        && !resume.duplicate
        && matches!(decision, PermissionDecision::Allow)
        && matches!(scope, PermissionScope::Session)
    {
        match resume.session_id.as_deref() {
            Some(session_id) => match crossing.as_ref() {
                Some(detail) => {
                    if let Some(key) = detail.session_key() {
                        orch.containment_grants.grant_crossing(session_id, key);
                    }
                }
                None => {
                    if let Some(tool_name) = permission_request_granted_tool_name(&record) {
                        orch.containment_grants.grant_tool(session_id, &tool_name);
                    }
                }
            },
            None => log::warn!(
                "permission {request_id}: allowed for the session, but run {} has no session to hold the grant, so it answers this request only",
                resume.run_id
            ),
        }
    }

    // WHY: attention bookkeeping is host-local, so the wake stays on orch.
    if let Some(issue_id) = resume.issue_id.as_deref() {
        orch.wake_for_issue(issue_id).await;
    }

    if !resume.duplicate && !batch_owned {
        let broadcast_json = if should_resume {
            with_resumed_by_answer(&finalized_json)
        } else {
            finalized_json
        };
        let _ = orch
            .permission_responses
            .send((request_id.to_string(), broadcast_json));
    }

    let change =
        crate::notify::permission_request_db_change_for_id(&owning_db, request_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", change);
    if let Some(HostWaitSuccessor::Successor {
        turn_id, inserted, ..
    }) = resume.successor.as_ref()
    {
        let action = if *inserted { "insert" } else { "update" };
        let change = crate::notify::turn_db_change_for_id(&owning_db, turn_id, action).await;
        let _ = orch.services.emitter.emit("db-change", change);
    }

    if should_resume {
        // WHY: a relinquished waiter may still be handing its turn to the park; resume only once
        // that park has landed.
        let park_owner = (batch_crossing || call_key.is_some())
            .then_some(resume.predecessor_turn_id.as_deref())
            .flatten()
            .and_then(|turn_id| {
                orch.process_state
                    .capture_turn_owner(&resume.run_id, turn_id)
            })
            .filter(|owner| !owner.accounting_only());
        if let Some(owner) = park_owner {
            let orch = orch.clone();
            let run_id = resume.run_id.clone();
            let issue_id = resume.issue_id.clone();
            let driver = orch.clone();
            crate::orchestrator::lifecycle::suspend_owned_run_after_handoff_then(
                &orch,
                &run_id,
                "permission_wait_suspended",
                Some(owner),
                move |parked| async move {
                    let result = match parked {
                        Ok(()) => {
                            resume_suspended_permission(
                                &driver,
                                &owning_db,
                                &record,
                                &resume,
                                &response_json,
                                crossing.as_ref(),
                                authority.as_ref(),
                                mint_failure.as_deref(),
                                decision,
                                scope,
                                &receipt,
                            )
                            .await
                        }
                        Err(error) => {
                            Err(format!("could not park permission predecessor: {error}"))
                        }
                    };
                    if let Err(error) = result {
                        record_permission_driver_failure(
                            &driver, &owning_db, &record.id, &resume, &error,
                        )
                        .await;
                    }
                },
            );
            return Ok(ResolveOutcome {
                duplicate: false,
                issue_id,
                withdrawn: None,
                prior: None,
            });
        }
        if let Err(error) = resume_suspended_permission(
            orch,
            &owning_db,
            &record,
            &resume,
            &response_json,
            crossing.as_ref(),
            authority.as_ref(),
            mint_failure.as_deref(),
            decision,
            scope,
            &receipt,
        )
        .await
        {
            record_permission_driver_failure(orch, &owning_db, request_id, &resume, &error).await;
        }
    } else if !resume.duplicate
        && !inline_waiter_was_present
        && resume.successor != Some(HostWaitSuccessor::ProviderTurnOpen)
        && !crossing
            .as_ref()
            .is_some_and(CrossingDetail::is_terminal_origin)
    {
        if batch_crossing {
            let error = format!(
                "no successor turn was available for the suspended batch: {:?}",
                resume.successor
            );
            record_permission_driver_failure(orch, &owning_db, request_id, &resume, &error).await;
        }
        log::warn!(
            "permission {request_id}: durably suspended but no successor turn was created \
             (predecessor turn missing); run {} may stay parked. job_id={:?}",
            resume.run_id,
            resume.job_id
        );
    }

    Ok(ResolveOutcome {
        duplicate: resume.duplicate,
        issue_id: resume.issue_id,
        withdrawn: None,
        prior: None,
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn answer_node_permission(
    orch: &Orchestrator,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_segment: &str,
    task_name: Option<&str>,
    perm_segment: &str,
    answer: PermissionAnswer,
) -> Result<ResolveOutcome, String> {
    let request_id = lookup_permission_request_for_node(
        &orch.db.local,
        project_key,
        number,
        exec_seq,
        node_segment,
        task_name,
        perm_segment,
    )
    .await?;
    resolve_permission_request(orch, &request_id, answer).await
}

async fn lookup_permission_request_for_node(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_segment: &str,
    task_name: Option<&str>,
    perm_segment: &str,
) -> Result<String, String> {
    let project_key = cairn_uri::canonical_project(project_key);
    let node_segment = node_segment.to_string();
    let task_name = task_name.map(str::to_string);
    let perm_segment = perm_segment.to_string();
    db.read(|conn| {
        let project_key = project_key.clone();
        let node_segment = node_segment.clone();
        let task_name = task_name.clone();
        let perm_segment = perm_segment.clone();
        Box::pin(async move {
            let owner = match task_name.as_deref() {
                None => format!("{project_key}/{number}/{exec_seq}/{node_segment}"),
                Some(task) => {
                    format!("{project_key}/{number}/{exec_seq}/{node_segment}/task/{task}")
                }
            };
            let mut project_rows = conn
                .query(
                    "SELECT id FROM projects WHERE key = ?1 COLLATE NOCASE LIMIT 2",
                    params![project_key.as_str()],
                )
                .await?;
            let _project_id = project_rows
                .next()
                .await?
                .map(|row| row.text(0))
                .transpose()?
                .ok_or_else(|| DbError::Row(format!("project {project_key} not found")))?;
            if project_rows.next().await?.is_some() {
                return Err(DbError::Row(format!(
                    "project key {project_key} is ambiguous"
                )));
            }

            let job_id = cairn_core_base::jobs::queries::job_id_for_node_coordinate_conn(
                conn,
                &project_key,
                number,
                exec_seq,
                &node_segment,
                task_name.as_deref(),
            )
            .await?
            .ok_or_else(|| {
                let kind = if task_name.is_some() { "task" } else { "node" };
                DbError::Row(format!("{kind} {owner} not found"))
            })?;
            let mut rows = conn
                .query(
                    "
                        SELECT pr.id
                        FROM permission_requests pr
                        JOIN runs r ON pr.run_id = r.id
                        JOIN jobs j ON COALESCE(pr.job_id, r.job_id) = j.id
                        WHERE j.id = ?1
                          AND pr.uri_segment = ?2
                        LIMIT 1
                        ",
                    params![job_id.as_str(), perm_segment.as_str()],
                )
                .await?;
            rows.next()
                .await?
                .map(|row| row.text(0))
                .transpose()?
                .ok_or_else(|| {
                    DbError::Row(format!("permission {perm_segment} not found for {owner}"))
                })
        })
    })
    .await
    .map_err(|e| e.to_string())
}

pub(crate) async fn pending_approval_notice_for_uri(
    orch: &Orchestrator,
    reference: &str,
) -> Option<&'static str> {
    let (project, number, exec_seq, node, task, segment) = match cairn_uri::parse_uri(reference)? {
        cairn_uri::CairnResource::NodePermission {
            project,
            number,
            exec_seq,
            node_id,
            segment,
        } => (project, number, exec_seq, node_id, None, segment),
        cairn_uri::CairnResource::TaskPermission {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            segment,
        } => (project, number, exec_seq, node_id, Some(task_name), segment),
        _ => return None,
    };
    let db = orch.db.for_project(&project).await;
    let request_id = lookup_permission_request_for_node(
        &db,
        &project,
        number,
        exec_seq,
        &node,
        task.as_deref(),
        &segment,
    )
    .await
    .ok()?;
    let record = get_permission_request_record(&db, &request_id).await.ok()?;
    if record.status != "pending" {
        return None;
    }
    operator_only_approval_notice(&record.tool_input, &orch.sandbox_deny_read())
}

fn build_permission_response_json(
    record: &PermissionRequestRecord,
    behavior: &str,
    structured: bool,
    answered_by: &str,
    note: Option<&str>,
) -> String {
    if structured {
        return match behavior {
            "deny" => {
                let mut response = serde_json::Map::new();
                response.insert("behavior".to_string(), "deny".into());
                if let Some(note) = note {
                    response.insert("message".to_string(), note.into());
                }
                response.insert(DENIED_BY_KEY.to_string(), answered_by.into());
                serde_json::Value::Object(response).to_string()
            }
            _ => serde_json::json!({"behavior": "allow"}).to_string(),
        };
    }

    let is_codex_mcp_elicitation = is_codex_mcp_elicitation_request(record);
    let is_codex_request = record.tool_name.starts_with("codex/") || is_codex_mcp_elicitation;
    if is_codex_mcp_elicitation {
        build_codex_mcp_elicitation_response(&record.tool_input, behavior).to_string()
    } else if is_codex_request {
        build_codex_permission_response(&record.tool_name, &record.tool_input, behavior).to_string()
    } else if behavior == "deny" {
        deny_response(note.unwrap_or("User denied"))
    } else {
        let original_input = serde_json::from_str::<serde_json::Value>(&record.tool_input)
            .unwrap_or(serde_json::json!({}));
        allow_response(&original_input)
    }
}

#[doc(hidden)]
pub fn with_grant_error(response_json: &str, error: &str) -> String {
    let mut value = serde_json::from_str::<serde_json::Value>(response_json)
        .unwrap_or_else(|_| serde_json::json!({"behavior": "allow"}));
    if let Some(object) = value.as_object_mut() {
        object.insert(
            GRANT_ERROR_KEY.to_string(),
            serde_json::Value::String(error.to_string()),
        );
    }
    value.to_string()
}

#[doc(hidden)]
pub const GRANT_ERROR_KEY: &str = "grantError";

#[doc(hidden)]
pub const HOLDER_DRIFT_KEY: &str = "holderDrift";

fn with_holder_drift(response_json: &str, note: &str) -> String {
    let mut value = serde_json::from_str::<serde_json::Value>(response_json)
        .unwrap_or_else(|_| serde_json::json!({"behavior": "allow"}));
    if let Some(object) = value.as_object_mut() {
        object.insert(
            HOLDER_DRIFT_KEY.to_string(),
            serde_json::Value::String(note.to_string()),
        );
    }
    value.to_string()
}

const RESUMED_BY_ANSWER_KEY: &str = "resumedByAnswer";

fn with_resumed_by_answer(response_json: &str) -> String {
    match serde_json::from_str::<serde_json::Value>(response_json) {
        Ok(serde_json::Value::Object(mut object)) => {
            object.insert(RESUMED_BY_ANSWER_KEY.into(), true.into());
            serde_json::Value::Object(object).to_string()
        }
        _ => response_json.to_string(),
    }
}

fn resumed_by_answer(response_json: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(response_json)
        .ok()
        .and_then(|value| value.get(RESUMED_BY_ANSWER_KEY)?.as_bool())
        .unwrap_or(false)
}

#[doc(hidden)]
pub fn should_resume_permission_response(
    crossing: Option<&CrossingDetail>,
    resume: &PermissionResponseResume,
    inline_waiter_was_present: bool,
) -> bool {
    !crossing.is_some_and(CrossingDetail::is_terminal_origin)
        && !resume.duplicate
        && resume
            .successor
            .as_ref()
            .is_some_and(HostWaitSuccessor::resumes_job)
        && !inline_waiter_was_present
}

pub(super) async fn continue_withdrawn_batch(
    orch: &Orchestrator,
    run_id: &str,
    request_id: &str,
    turn_id: &str,
    job_id: &str,
    successor: &HostWaitSuccessor,
    notice: String,
) -> DbResult<bool> {
    let Ok(record) = get_permission_request_record(&orch.db.local, request_id).await else {
        return Ok(false);
    };
    if !(parse_crossing_detail(&record.tool_input)
        .as_ref()
        .is_some_and(CrossingDetail::is_batch)
        && successor.resumes_job())
    {
        return Ok(false);
    }
    let db = &orch.db.local;
    let session_id = db
        .query_opt_text(
            "SELECT session_id FROM runs WHERE id = ?1 AND session_id IS NOT NULL",
            (run_id.to_string(),),
        )
        .await?;
    let resume = PermissionResponseResume {
        run_id: run_id.to_string(),
        session_id: session_id.clone(),
        issue_id: None,
        predecessor_turn_id: Some(turn_id.to_string()),
        successor: Some(successor.clone()),
        job_id: Some(job_id.to_string()),
        duplicate: false,
        withdrawn_notice: None,
    };
    let result = if let Some(session_id) = session_id {
        finish_resume(
            orch,
            db,
            &record,
            &resume,
            &session_id,
            job_id,
            (notice, true),
            None,
        )
        .await
    } else {
        Err("the withdrawn permission's run had no session".into())
    };
    if let Err(error) = result {
        record_permission_driver_failure(orch, db, request_id, &resume, &error).await;
    }
    Ok(true)
}

async fn record_permission_driver_failure(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    resume: &PermissionResponseResume,
    error: &str,
) {
    if let (Some(job_id), Some(HostWaitSuccessor::Successor { turn_id, .. })) =
        (resume.job_id.as_deref(), resume.successor.as_ref())
    {
        crate::runs::host_wait_successor::settle_failed_host_wait_driver(
            orch,
            db,
            job_id,
            turn_id,
            HostWaitKind::Permission,
        )
        .await;
    }
    record_resume_error(orch, db, HostWaitKind::Permission, request_id, error).await;
    log::warn!("Failed to resume after permission {request_id}: {error}");
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn resume_suspended_permission(
    orch: &Orchestrator,
    owning_db: &LocalDb,
    record: &PermissionRequestRecord,
    resume: &PermissionResponseResume,
    response_json: &str,
    crossing: Option<&CrossingDetail>,
    authority: Option<&super::authority_prompt::AuthorityPromptDetail>,
    mint_failure: Option<&str>,
    decision: PermissionDecision,
    scope: PermissionScope,
    resolution: &cairn_db::models::ResolutionReceipt,
) -> Result<(), String> {
    let Some(session_id) = resume.session_id.as_deref() else {
        if crossing.is_some_and(CrossingDetail::is_batch) {
            return Err("the suspended batch no longer has a session for its result".into());
        }
        log::warn!(
            "permission {}: skipping durable resume — run {} has no session_id; \
             the run will not be resumed",
            record.id,
            resume.run_id
        );
        return Ok(());
    };
    let Some(job_id) = resume.job_id.as_deref() else {
        if crossing.is_some_and(CrossingDetail::is_batch) {
            return Err("the suspended batch no longer has a job to continue".into());
        }
        log::warn!(
            "permission {}: skipping durable resume — request on run {} has no owning \
             job; the run will not be resumed",
            record.id,
            resume.run_id
        );
        return Ok(());
    };

    if crossing.is_some_and(CrossingDetail::is_batch) {
        let stopped = owning_db
            .query_opt_i64(
                "SELECT 1 FROM runs r LEFT JOIN turns t ON t.id = ?2
             WHERE r.id = ?1 AND (r.exit_reason = 'user_stop'
                OR t.end_reason = 'user_stop'
                OR EXISTS (SELECT 1 FROM turns s WHERE s.id = ?3 AND s.state = 'cancelled'))",
                params![
                    resume.run_id.as_str(),
                    resume.predecessor_turn_id.as_deref(),
                    resume.successor_turn_id()
                ],
            )
            .await
            .map_err(|error| {
                format!("could not revalidate the permission continuation: {error}")
            })?;
        if stopped.is_some() {
            return Err("the asking run stopped before the permission could continue".into());
        }
    }

    if let Some(detail) = authority {
        if let Some(error) = mint_failure {
            return finish_resume(
                orch,
                owning_db,
                record,
                resume,
                session_id,
                job_id,
                (
                    format!(
                        "Approval could not be recorded, so it did not take effect: {error}. \
                         Nothing was changed; ask again."
                    ),
                    true,
                ),
                Some(resolution),
            )
            .await;
        }
        let (content, is_error) = match decision {
            PermissionDecision::Deny => (
                denial_text(
                    &format!(
                        "{} (scope: {})",
                        detail.authority.summary,
                        detail.scope_shorthand()
                    ),
                    response_json,
                ),
                true,
            ),
            PermissionDecision::Allow => {
                let reply = re_dispatch_request(orch, &detail.verb, &detail.request).await;
                if has_pending_permission_request(owning_db, &resume.run_id)
                    .await
                    .map_err(|error| format!("Could not check pending permission waits: {error}"))?
                {
                    return Ok(());
                }
                reply
            }
        };
        return finish_resume(
            orch,
            owning_db,
            record,
            resume,
            session_id,
            job_id,
            (content, is_error),
            Some(resolution),
        )
        .await;
    }

    let (content, is_error) = match crossing {
        Some(detail) => {
            let notes = detail.call_notes.clone();
            let (text, is_error) = match decision {
                PermissionDecision::Deny => (denial_text(&detail.summary, response_json), true),
                PermissionDecision::Allow => {
                    let selected = if detail.is_batch() {
                        let Some(selected) = super::fence::fenced_item_selection(
                            &detail.request,
                            detail.item_stream_id.as_deref(),
                        ) else {
                            return finish_resume(
                            orch,
                            owning_db,
                            record,
                            resume,
                            session_id,
                            job_id,
                            (
                                cairn_common::adjustment::with_rendered(
                                    "Approved, but the denied item could not be identified safely. No items were rerun. Inspect existing effects before retrying the item alone.".into(),
                                    &detail.call_notes,
                                ),
                                true,
                            ),
                            Some(resolution),
                        )
                        .await;
                        };
                        Some(selected)
                    } else {
                        None
                    };
                    if detail.is_batch() && matches!(scope, PermissionScope::Session) {
                        if let Some(key) = detail.session_key() {
                            orch.containment_grants.grant_crossing(session_id, key);
                        }
                    }
                    let approved_call = matches!(scope, PermissionScope::Once)
                        .then(|| {
                            detail
                                .session_key()
                                .zip(containment_grants::CallId::of(&detail.request))
                        })
                        .flatten()
                        .map(|(key, call)| orch.containment_grants.admit_once(call, key));
                    if let Some(selected) = selected {
                        let output =
                            re_dispatch_output(orch, &detail.verb, &selected.request).await;
                        drop(approved_call);
                        match crate::runs::batches::settlement::BatchAnswer::from_envelope(output)
                            .into_permission_reply()
                        {
                            Some((mut text, is_error)) => {
                                if let Some(note) = selected.partial_note() {
                                    text.push_str("\n\n");
                                    text.push_str(&note);
                                }
                                (text, is_error)
                            }
                            None => return Ok(()),
                        }
                    } else {
                        let request = detail.replay_request(&resume.run_id);
                        let reply = re_dispatch_request(orch, &detail.verb, &request).await;
                        drop(approved_call);
                        if has_pending_permission_request(owning_db, &resume.run_id)
                            .await
                            .map_err(|error| {
                                format!("Could not check pending permission waits: {error}")
                            })?
                        {
                            return Ok(());
                        }
                        reply
                    }
                }
            };
            (
                cairn_common::adjustment::with_rendered(text, &notes),
                is_error,
            )
        }
        None => (response_json.to_string(), false),
    };

    finish_resume(
        orch,
        owning_db,
        record,
        resume,
        session_id,
        job_id,
        (content, is_error),
        Some(resolution),
    )
    .await
}

#[doc(hidden)]
pub async fn recover_permission_answers(orch: &Orchestrator, boot_at: i64) -> DbResult<()> {
    let db = &orch.db.local;
    let pending = db
        .query_all(
            concat!(
                "SELECT pr.id, pr.run_id, pr.turn_id, r.session_id, t.job_id, t.id,
                    pr.resolution_id, pr.resolution_surface, pr.resolution_provider,
                    pr.resolution_conversation, pr.resolution_actor, pr.responded_at,
                    pr.tool_use_id
             FROM jobs j JOIN turns t ON t.id = j.current_turn_id
             JOIN permission_requests pr ON pr.job_id = j.id
             JOIN runs r ON r.id = pr.run_id
             WHERE t.state = 'pending' AND t.started_at IS NULL AND pr.responded_at < ?1
               AND r.session_id IS NOT NULL AND COALESCE(r.exit_reason, '') <> 'user_stop'
               AND ",
                cairn_db::permission_owns_successor_sql!(),
                " AND NOT EXISTS (
                     SELECT 1 FROM permission_requests later
                     WHERE later.run_id = pr.run_id AND later.tool_use_id = pr.tool_use_id
                       AND later.turn_id = t.id AND later.rowid > pr.rowid
                 )
                 AND NOT EXISTS (
                     SELECT 1 FROM permission_requests waiting
                     WHERE waiting.run_id = pr.run_id AND waiting.tool_use_id = pr.tool_use_id
                       AND waiting.status = 'pending' AND waiting.turn_id = t.id
                 )
             ORDER BY pr.responded_at, pr.id"
            ),
            (boot_at,),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.text(4)?,
                    row.text(5)?,
                    cairn_db::models::ResolutionReceipt {
                        id: row.opt_text(6)?,
                        surface: row.opt_text(7)?.unwrap_or_else(|| "unknown".to_string()),
                        provider: row.opt_text(8)?,
                        conversation: row.opt_text(9)?,
                        actor: row.opt_text(10)?,
                        resolved_at: row.i64(11)? * 1000,
                    },
                    row.text(12)?,
                ))
            },
        )
        .await?;

    let mut groups: Vec<(String, Vec<_>)> = Vec::new();
    for answer in pending {
        match groups.iter_mut().find(|(turn, _)| *turn == answer.5) {
            Some((_, answers)) => answers.push(answer),
            None => groups.push((answer.5.clone(), vec![answer])),
        }
    }
    for (turn_id, mut answers) in groups {
        let (_, run_id, predecessor, ..) = &answers[0];
        let order = crate::orchestrator::lifecycle::call_order(db, run_id, predecessor)
            .await
            .unwrap_or_default();
        answers.sort_by_key(|answer| {
            order
                .iter()
                .position(|id| *id == answer.7)
                .unwrap_or(usize::MAX)
        });
        recover_shared_successor(orch, db, &turn_id, answers).await?;
    }
    Ok(())
}

const RECOVERED_RESULT_WRITE_ATTEMPTS: u64 = 3;

type RecoveredAnswer = (
    String,
    String,
    String,
    String,
    String,
    String,
    cairn_db::models::ResolutionReceipt,
    String,
);

async fn recover_shared_successor(
    orch: &Orchestrator,
    db: &LocalDb,
    turn_id: &str,
    answers: Vec<RecoveredAnswer>,
) -> DbResult<()> {
    let group: Vec<String> = answers.iter().map(|answer| answer.0.clone()).collect();
    let mut delivered: Vec<(String, String, String)> = Vec::new();
    for (id, run_id, predecessor, session_id, job_id, _, receipt, _) in answers {
        let turn_id = turn_id.to_string();
        let record = get_permission_request_record(db, &id).await?;
        let crossing = parse_crossing_detail(&record.tool_input).filter(CrossingDetail::is_batch);
        let authority = super::authority_prompt::parse_authority_detail(&record.tool_input)
            .filter(|detail| !detail.queue_move_ask);
        let subject = match (&crossing, &authority) {
            (Some(crossing), _) => crossing.summary.clone(),
            (None, Some(detail)) => format!(
                "{} (scope: {})",
                detail.authority.summary,
                detail.scope_shorthand()
            ),
            (None, None) => continue,
        };
        let resume = PermissionResponseResume {
            run_id,
            session_id: Some(session_id.clone()),
            job_id: Some(job_id.clone()),
            predecessor_turn_id: Some(predecessor),
            issue_id: None,
            successor: Some(HostWaitSuccessor::Successor {
                turn_id: turn_id.clone(),
                inserted: false,
                state: TurnState::Pending,
            }),
            duplicate: false,
            withdrawn_notice: None,
        };
        // WHY: archival keeps a `tool_result` row's `toolUseId` but moves `toolResult` out of
        // `data`; a row whose text is gone still answers the call.
        let existing = db
            .query_all(
                "SELECT json_extract(data, '$.toolResult') FROM events
             WHERE run_id = ?1 AND event_type = 'tool_result'
               AND json_extract(data, '$.toolUseId') = ?2
             ORDER BY sequence DESC LIMIT 1",
                params![resume.run_id.as_str(), record.tool_use_id.as_str()],
                |row| row.opt_text(0),
            )
            .await?
            .into_iter()
            .next();
        if let Some(stored) = existing {
            let content = stored.unwrap_or_else(|| {
                "This call's result was recorded before Cairn restarted and has since been archived. Cairn did not deliver or rerun it again.".to_string()
            });
            delivered.push((id, job_id, content));
            continue;
        }
        let text = if record.status == "denied" {
            denial_text(&subject, record.response.as_deref().unwrap_or("{}"))
        } else if crossing.is_some() {
            "This batch was approved before Cairn restarted, but its execution outcome is unknown. Cairn did not rerun it. Check the target before retrying.".to_string()
        } else {
            "This request was approved before Cairn restarted, but its outcome is unknown. Cairn did not rerun it. Check the target before retrying: a retry passes the authority check again, which acts only on a grant the approval recorded and asks again otherwise.".to_string()
        };
        let mut attempt = 1;
        let stored = loop {
            match crate::execution::jobs::store_tool_result_event_with_resolution(
                orch,
                &resume.run_id,
                &session_id,
                &record.tool_use_id,
                &text,
                true,
                chrono::Utc::now().timestamp() as i32,
                resume.predecessor_turn_id.as_deref(),
                Some(&receipt),
            ) {
                Ok(_) => break Ok(()),
                Err(error) if attempt < RECOVERED_RESULT_WRITE_ATTEMPTS => {
                    log::warn!(
                        "permission {id}: could not store its recovered result \
                         (attempt {attempt}): {error}; retrying"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(250 * attempt)).await;
                    attempt += 1;
                }
                Err(error) => break Err(error),
            }
        };
        match stored {
            Ok(()) => delivered.push((id, job_id, text)),
            Err(error) => {
                let reason = format!(
                    "Cairn restarted before this answer's continuation began and could not \
                     record the call's result ({error}). Nothing was rerun; ask again if the \
                     work is still needed."
                );
                match crate::runs::host_wait_successor::settle_failed_permission_group(
                    orch, db, &job_id, &turn_id, &group, &reason,
                )
                .await
                {
                    Ok(true) => log::warn!("permission {id}: {reason}"),
                    Ok(false) => log::warn!(
                        "permission {id}: could not store its recovered result ({error}), and \
                         successor {turn_id} is no longer pending to settle"
                    ),
                    Err(settle) => log::warn!(
                        "permission {id}: could not store its recovered result ({error}) or \
                         settle its group ({settle}); the next boot recovers it again"
                    ),
                }
                return Ok(());
            }
        }
    }
    let Some((first, job_id, _)) = delivered.first() else {
        return Ok(());
    };
    let content = delivered
        .iter()
        .map(|(_, _, content)| content.as_str())
        .collect::<Vec<_>>()
        .join("\n\n");
    continue_into_host_wait_successor(
        orch,
        db,
        &HostWaitAnswer::permission(first),
        job_id,
        turn_id,
        &content,
    )
    .await;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn finish_resume(
    orch: &Orchestrator,
    owning_db: &LocalDb,
    record: &PermissionRequestRecord,
    resume: &PermissionResponseResume,
    session_id: &str,
    job_id: &str,
    result: (String, bool),
    resolution: Option<&cairn_db::models::ResolutionReceipt>,
) -> Result<(), String> {
    let (content, is_error) = result;
    let now = chrono::Utc::now().timestamp() as i32;
    crate::execution::jobs::store_tool_result_event_with_resolution(
        orch,
        &resume.run_id,
        session_id,
        &record.tool_use_id,
        &content,
        is_error,
        now,
        resume.predecessor_turn_id.as_deref(),
        resolution,
    )?;

    match resume.successor.as_ref() {
        Some(HostWaitSuccessor::Successor { turn_id, .. }) => {
            continue_into_host_wait_successor(
                orch,
                owning_db,
                &HostWaitAnswer::permission(&record.id),
                job_id,
                turn_id,
                &content,
            )
            .await;
            Ok(())
        }
        Some(HostWaitSuccessor::JobBusy { .. } | HostWaitSuccessor::ForeignSuccessor { .. }) => {
            if let Err(error) = crate::execution::jobs::continue_job_or_enqueue(
                orch,
                job_id,
                Some(&content),
                None,
                Some(&record.id),
            ) {
                let reason = format!("the job was busy and queueing the result failed: {error}");
                record_resume_error(
                    orch,
                    owning_db,
                    HostWaitKind::Permission,
                    &record.id,
                    &reason,
                )
                .await;
                return Err(reason);
            }
            Ok(())
        }
        other => Err(format!(
            "no turn to continue after permission (successor: {other:?})"
        )),
    }
}

async fn journal_permission_authority_refusal(
    orch: &Orchestrator,
    record: &PermissionRequestRecord,
    detail: &super::authority_prompt::AuthorityPromptDetail,
    answer: &PermissionAnswer,
) {
    let (decision_actor, appearance_snapshot) = answer
        .decision_attribution()
        .map(|(actor, snapshot)| (Some(actor.clone()), Some(snapshot.clone())))
        .unwrap_or((None, None));
    let event = cairn_db::storage::authority::NewAuthorizationEvent {
        scope: detail.authority.scope.clone(),
        mutation: detail.authority.mutation_str().map(str::to_string),
        summary: detail.authority.summary.clone(),
        outcome: "forbidden".to_string(),
        reason: detail.reason.as_str().to_string(),
        principal: detail.principal.clone(),
        audience: detail.audience.clone(),
        run_id: detail.request.run_id.clone(),
        request_uri: Some(record.id.clone()),
        grant_id: None,
        decision_actor,
        appearance_snapshot,
        request_acceptance: None,
        slot_use: None,
        decided_at: chrono::Utc::now().timestamp(),
    };
    if let Err(error) = cairn_db::storage::authority::append_event(&orch.db.local, event).await {
        log::warn!(
            "permission {}: failed to journal refused authority decision: {error}",
            record.id
        );
    }
}

fn queue_ask_target(
    detail: &super::authority_prompt::AuthorityPromptDetail,
) -> Result<(&str, usize), String> {
    let movement = &detail.request.payload["changes"][0]["payload"]["move"];
    let execution = movement["execution"]
        .as_str()
        .ok_or("The stored queue move has no execution.")?;
    let position = movement["position"]
        .as_u64()
        .and_then(|n| usize::try_from(n).ok())
        .filter(|n| *n > 0)
        .ok_or("The stored queue move has no valid position.")?;
    Ok((execution, position))
}

fn queue_ask_authority(
    detail: &super::authority_prompt::AuthorityPromptDetail,
) -> Result<cairn_common::authorization::AuthorityRequest, String> {
    let (execution, position) = queue_ask_target(detail)?;
    let act = crate::execution::queue::move_digest(execution, position);
    if !detail
        .act
        .as_ref()
        .is_some_and(|binding| binding.names(&act))
    {
        return Err("The stored queue move no longer matches the approved act.".into());
    }
    Ok(detail.authority.clone().with_act(act))
}

async fn apply_approved_queue_move(
    orch: &Orchestrator,
    detail: &super::authority_prompt::AuthorityPromptDetail,
    filed_at: i64,
) -> Result<usize, String> {
    let (execution, position) = queue_ask_target(detail)?;
    let target = detail.request.payload["changes"][0]["target"]
        .as_str()
        .and_then(cairn_uri::parse_uri);
    let Some(cairn_uri::CairnResource::ProjectQueue { project }) = target else {
        return Err("The stored move does not name a project queue.".into());
    };
    let project_db = orch.db.for_project(&project).await;
    let project_id = cairn_core_base::run_context::project_id_by_key(&project_db, &project).await?;
    let thread = match &detail.queue_move_owner {
        Some(owner) => owner.thread_id.clone(),
        None => Some(
            detail
                .authority
                .facts
                .acting_thread
                .clone()
                .ok_or("The stored move has no acting thread.")?,
        ),
    };
    let actor = crate::execution::placement::protection::Actor {
        provenance: serde_json::to_value(&detail.principal).map_err(|error| error.to_string())?,
        project_id: Some(project_id),
        thread_id: thread,
    };
    crate::execution::queue::move_on_approval(
        orch,
        actor,
        execution.to_owned(),
        position,
        project_db,
        filed_at,
        detail.queue_move_owner.is_none(),
    )
    .await
}

async fn queue_move_location(
    orch: &Orchestrator,
    detail: &super::authority_prompt::AuthorityPromptDetail,
) -> String {
    let Ok((execution, _)) = queue_ask_target(detail) else {
        return "The stored entry could not be identified. Read the queue for its current position.".into();
    };
    let state = match crate::execution::queue::read(orch).await {
        Ok(state) => state,
        Err(error) => {
            log::warn!("Could not read queue position for refused move of {execution}: {error}");
            return "Its current position could not be read. Read the queue before retrying."
                .into();
        }
    };
    match state.item(execution) {
        Some(item) if item.parked => "The entry is parked.".into(),
        Some(_) => state.shown_position(execution).map_or_else(
            || "The entry is not in a numbered queue position.".into(),
            |rank| format!("The entry is now at position {rank}."),
        ),
        _ => "The entry is no longer in the queue.".into(),
    }
}

async fn mint_authority_grant(
    orch: &Orchestrator,
    record: &PermissionRequestRecord,
    detail: &super::authority_prompt::AuthorityPromptDetail,
    answer: &PermissionAnswer,
    resume: &PermissionResponseResume,
) -> Result<(), String> {
    let lifetime = if detail.queue_move_ask || detail.authority.approves_once_only() {
        AuthorityLifetimeKind::Once
    } else {
        answer.grant_lifetime()
    };
    let fresh = if detail.minted.is_empty() {
        None
    } else {
        Some(crate::authorization::holder::holder_facts_for_run(orch, &record.run_id).await?)
    };
    let constraints = match detail.minted_for_answer(fresh, lifetime)? {
        Some(frozen) => frozen,
        None => cairn_common::authorization::AuthorityConstraintSet::for_approval(
            &detail.authority,
            detail.act.as_ref(),
            lifetime,
        )?,
    };

    let (decision_actor, appearance_snapshot) = answer.decision_attribution().ok_or_else(|| {
        "an authority grant requires authenticated decision attribution".to_string()
    })?;
    decision_actor
        .validate_at(PrincipalPosition::DecisionActor)
        .map_err(|error| error.to_string())?;
    appearance_snapshot
        .validate()
        .map_err(|error| error.to_string())?;
    if appearance_snapshot.principal() != decision_actor {
        return Err("the durable grant actor must equal the appearance principal".to_string());
    }

    let request = if detail.queue_move_ask {
        queue_ask_authority(detail)?
    } else {
        detail.authority.clone()
    };
    let issue = crate::authorization::GrantIssue {
        request,
        principal: detail.principal.clone(),
        audience: detail.audience.clone(),
        lifetime,
        request_id: Some(record.id.clone()),
        turn_id: resume
            .successor_turn_id()
            .map(str::to_string)
            .or_else(|| resume.predecessor_turn_id.clone()),
        session_id: resume.session_id.clone(),
        expires_at: answer.expires_at,
        provenance: cairn_common::authorization::AuthorityProvenance {
            issuer: answer.issuer().to_string(),
            decision_actor: Some(decision_actor.clone()),
            appearance_snapshot: Some(appearance_snapshot.clone()),
            approver: None,
            request_uri: Some(record.id.clone()),
            node_uri: detail.principal.node_uri.clone(),
            rationale: None,
            delegated_from: Vec::new(),
        },
        constraints,
    };
    if detail.queue_move_ask {
        let actor = crate::authorization::resolve_actor(orch, &detail.request)
            .await
            .ok_or("The run that filed the queue move is no longer available.")?;
        return crate::authorization::spend_queue_move_approval(&actor, issue).await;
    }
    mint_issued_grant(orch, issue).await
}

async fn mint_issued_grant(
    orch: &Orchestrator,
    issue: crate::authorization::GrantIssue,
) -> Result<(), String> {
    // WHY: grants live in the private database on every path. A team run's answer executes only on
    // the runner owning the execution (`team_remote_intents` gates on
    // `executions.runner_device_id`), so the mint lands where the re-check reads.
    crate::authorization::issue_grant(&orch.db.local, issue)
        .await
        .map(|_| ())
}

#[doc(hidden)]
pub async fn has_pending_permission_request(db: &LocalDb, run_id: &str) -> DbResult<bool> {
    db.query_opt_i64(
        concat!(
            "SELECT 1 FROM permission_requests pr WHERE pr.run_id=?1 AND ",
            cairn_db::pending_permission_sql!(),
            " LIMIT 1"
        ),
        [run_id.to_owned()],
    )
    .await
    .map(|pending| pending.is_some())
}

#[cfg(test)]
#[tokio::test]
async fn a_failed_pending_permission_lookup_is_not_a_negative_answer() {
    let db = cairn_core_base::storage::migrated_test_db("permission-lookup-error.db").await;
    db.execute(
        "ALTER TABLE permission_requests RENAME TO inaccessible_permissions",
        (),
    )
    .await
    .unwrap();
    assert!(has_pending_permission_request(&db, "run-1").await.is_err());
}

async fn re_dispatch_request(
    orch: &Orchestrator,
    verb: &str,
    request: &McpCallbackRequest,
) -> (String, bool) {
    let output = re_dispatch_output(orch, verb, request).await;
    re_dispatched_reply(verb, output)
}

async fn re_dispatch_output(
    orch: &Orchestrator,
    verb: &str,
    request: &McpCallbackRequest,
) -> String {
    orch.callbacks()
        .replay_approved_callback(orch, verb, request)
        .await
}

#[doc(hidden)]
pub fn re_dispatched_reply(verb: &str, output: String) -> (String, bool) {
    if cairn_common::call_shape::is_change_tool_name(verb) {
        let shown = cairn_common::delivery::change_result_text(&output);
        return (shown.text, shown.is_error);
    }
    (output, false)
}

pub enum PermissionVerificationFacts {
    Lifetime {
        place: Option<String>,
        scope: String,
        mode: String,
        binding: String,
    },
    AllowAll {
        node: String,
        agent_id: String,
        run_id: String,
    },
}

pub async fn permission_verification_facts(
    orch: &Orchestrator,
    request_id: &str,
    allow_all: bool,
    lifetime: AuthorityLifetimeKind,
) -> Result<PermissionVerificationFacts, String> {
    let db = cairn_core_base::routing::owning_db_for_permission_request(&orch.db, request_id)
        .await
        .map_err(|error| error.to_string())?;
    let record = get_permission_request_record(&db, request_id)
        .await
        .map_err(|error| error.to_string())?;
    if record.status != "pending" {
        return Err("That permission request is no longer pending".into());
    }
    let authority = super::authority_prompt::parse_authority_detail(&record.tool_input);
    if allow_all {
        if authority.is_some() {
            return Err("An authority request cannot turn off an agent's fence".into());
        }
        let target = load_permission_snapshot_target(&db, request_id).await?;
        if !target
            .snapshot
            .is_some_and(|snapshot| snapshot.agents.contains_key(&target.agent_id))
        {
            return Err("The requesting agent is not in the execution snapshot".into());
        }
        let node = cairn_core_base::jobs::queries::home_uri_for_job(&db, &target.job_id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or("The requesting agent has no node address")?;
        return Ok(PermissionVerificationFacts::AllowAll {
            node,
            agent_id: target.agent_id,
            run_id: record.run_id,
        });
    }
    let detail = authority.ok_or("The permission request does not mint an authority grant")?;
    if detail.queue_move_ask || detail.authority.is_queue_move() {
        return Err("A queue move can only be approved once".into());
    }
    if detail.authority.is_client_revoke() {
        return Err("Revoking API clients can only be approved once".into());
    }
    let minted = if detail.minted.is_empty() {
        None
    } else {
        let fresh =
            crate::authorization::holder::holder_facts_for_run(orch, &record.run_id).await?;
        match detail.minted_for_answer(Some(fresh), lifetime) {
            Ok(set) => set,
            Err(error) if error == super::authority_prompt::HOLDER_DRIFT_REFUSAL => {
                return Err(retire_drifted_card(orch, &db, &record).await);
            }
            Err(error) => return Err(error),
        }
    };
    let labels = binding_labels(&db, minted.as_ref(), &detail.authority.scope).await;
    Ok(PermissionVerificationFacts::Lifetime {
        place: detail
            .authority
            .bucket_place()
            .is_none()
            .then(|| detail.scope_shorthand()),
        scope: detail.scope_shorthand(),
        mode: detail.authority.mutation_str().unwrap_or("read").into(),
        binding: grant_verification_binding(
            &detail.principal,
            &detail.audience,
            minted.as_ref(),
            &detail.authority.scope,
            lifetime,
            &labels,
        )?,
    })
}

async fn retire_drifted_card(
    orch: &Orchestrator,
    db: &LocalDb,
    record: &PermissionRequestRecord,
) -> String {
    let drift = super::authority_prompt::HOLDER_DRIFT_REFUSAL;
    match supersede_drifted_card(orch, db, record).await {
        Ok(Some(replacement)) => {
            let notice = serde_json::json!({
                "withdrawn": { "cause": cairn_core_base::handoff::WithdrawalCause::Superseded },
                HOLDER_DRIFT_KEY: drift,
                REPLACED_BY_KEY: replacement,
            })
            .to_string();
            let _ = orch.permission_responses.send((record.id.clone(), notice));
            format!(
                "Nothing was approved: {drift}. The card was replaced by request {replacement}, \
                 which shows the holder as it is now."
            )
        }
        Ok(None) => "That permission request is no longer pending".into(),
        Err(error) => {
            format!("Nothing was approved: {drift}, and the card could not be replaced: {error}")
        }
    }
}

pub(crate) const REPLACED_BY_KEY: &str = "replacedBy";

async fn card_owning_call(db: &LocalDb, mut request_id: String) -> String {
    // WHY: each hop needs a drift while one call waits; bound the walk.
    for _ in 0..8 {
        let next = db
            .query_opt(
                "SELECT response FROM permission_requests \
                 WHERE id = ?1 AND status = 'withdrawn'"
                    .to_string(),
                (request_id.clone(),),
                |row| row.opt_text(0),
            )
            .await
            .ok()
            .flatten()
            .flatten()
            .and_then(|response| replaced_by(&response));
        match next {
            Some(next) => request_id = next,
            None => break,
        }
    }
    request_id
}

fn replaced_by(response_json: &str) -> Option<String> {
    serde_json::from_str::<serde_json::Value>(response_json)
        .ok()?
        .get(REPLACED_BY_KEY)?
        .as_str()
        .map(str::to_string)
}

#[doc(hidden)]
pub async fn supersede_drifted_card(
    orch: &Orchestrator,
    db: &LocalDb,
    record: &PermissionRequestRecord,
) -> Result<Option<String>, String> {
    let detail = super::authority_prompt::parse_authority_detail(&record.tool_input)
        .ok_or("the stored card is not an authority request")?;
    let fresh = crate::authorization::holder::holder_facts_for_run(orch, &record.run_id).await?;
    let card = detail.refreshed(fresh);
    let tool_input = serde_json::to_string(&card).map_err(|error| error.to_string())?;
    let replacement = ids::mint_child(&record.run_id);
    // WHY: the superseded row names its replacement so a wait that parks before the broadcast
    // notice reaches it still finds the card that owns its call.
    let withdrawn = serde_json::json!({
        "withdrawn": { "cause": cairn_core_base::handoff::WithdrawalCause::Superseded },
        REPLACED_BY_KEY: replacement,
    })
    .to_string();
    let now = chrono::Utc::now().timestamp() as i32;
    let filed = db
        .write(|conn| {
            let (old, replacement, run_id, tool_use_id, tool_name, tool_input, withdrawn) = (
                record.id.clone(),
                replacement.clone(),
                record.run_id.clone(),
                record.tool_use_id.clone(),
                record.tool_name.clone(),
                tool_input.clone(),
                withdrawn.clone(),
            );
            Box::pin(async move {
                let changed = conn
                    .execute(
                        "UPDATE permission_requests \
                         SET status = 'withdrawn', response = ?2, responded_at = ?3 \
                         WHERE id = ?1 AND status = 'pending'",
                        params![old.as_str(), withdrawn.as_str(), now],
                    )
                    .await?;
                if changed == 0 {
                    return Ok(None);
                }
                let _ = cairn_db::stored_status::notifications::permission_closed(
                    conn,
                    &old,
                    i64::from(now),
                )
                .await?;
                let mut rows = conn
                    .query(
                        "SELECT job_id, turn_id FROM permission_requests WHERE id = ?1",
                        params![old.as_str()],
                    )
                    .await?;
                let (job_id, turn_id) = match rows.next().await? {
                    Some(row) => (row.opt_text(0)?, row.opt_text(1)?),
                    None => (None, None),
                };
                drop(rows);
                let uri_segment = match job_id.as_deref() {
                    Some(job_id) => {
                        let mut rows = conn
                            .query(
                                "SELECT COUNT(*) FROM permission_requests pr \
                                 JOIN runs r ON pr.run_id = r.id WHERE r.job_id = ?1",
                                params![job_id],
                            )
                            .await?;
                        let ordinal = rows
                            .next()
                            .await?
                            .and_then(|row| row.i64(0).ok())
                            .unwrap_or(0)
                            + 1;
                        Some(format!("perm-{ordinal}"))
                    }
                    None => None,
                };
                conn.execute(
                    "INSERT INTO permission_requests (\
                        id, run_id, job_id, tool_use_id, tool_name, tool_input, \
                        status, created_at, turn_id, uri_segment\
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'pending', ?7, ?8, ?9)",
                    params![
                        replacement.as_str(),
                        run_id.as_str(),
                        job_id.as_deref(),
                        tool_use_id.as_str(),
                        tool_name.as_str(),
                        tool_input.as_str(),
                        now,
                        turn_id.as_deref(),
                        uri_segment.as_deref()
                    ],
                )
                .await?;
                let _ = cairn_db::stored_status::notifications::permission_filed(
                    conn,
                    &replacement,
                    job_id.as_deref(),
                    i64::from(now),
                )
                .await?;
                Ok(Some(replacement))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let Some(replacement) = filed else {
        return Ok(None);
    };
    let emitter = &*orch.services.emitter;
    for (id, action) in [
        (record.id.as_str(), "update"),
        (replacement.as_str(), "insert"),
    ] {
        let change = crate::notify::permission_request_db_change_for_id(db, id, action).await;
        let _ = emitter.emit("db-change", change);
    }
    let _ = emitter.emit(
        "permission-request",
        serde_json::json!({
            "requestId": replacement,
            "runId": record.run_id,
            "toolUseId": record.tool_use_id,
            "toolName": record.tool_name,
            "input": serde_json::to_value(&card).unwrap_or_default(),
        }),
    );
    Ok(Some(replacement))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BindingLabels {
    pub holder: Option<String>,
    pub bucket_thread: Option<String>,
    pub bucket_name: Option<String>,
}

async fn binding_labels(
    db: &LocalDb,
    constraints: Option<&cairn_common::authorization::AuthorityConstraintSet>,
    scope: &cairn_common::authorization::AuthorityScope,
) -> BindingLabels {
    use cairn_common::standing_grant::GrantHolder;
    let holder = constraints.and_then(|set| set.holder()).cloned();
    let place = scope.bucket_place();
    let bucket_thread = place.as_ref().map(|place| place.thread_id.clone());
    let bucket_id = place.map(|place| place.bucket_id);
    db.read(move |conn| {
        let (holder, bucket_thread, bucket_id) =
            (holder.clone(), bucket_thread.clone(), bucket_id.clone());
        Box::pin(async move {
            async fn thread_uri(
                conn: &cairn_db::storage::TrackedConnection,
                thread_id: &str,
            ) -> Option<String> {
                cairn_db::lineage::home_for_thread_conn(conn, thread_id)
                    .await
                    .ok()
                    .flatten()
                    .map(|(project, home)| cairn_uri::build_thread_uri(&project, &home))
            }
            let holder = match holder {
                Some(GrantHolder::Issue { issue_id, .. }) => {
                    cairn_db::lineage::issue_uri_conn(conn, &issue_id)
                        .await
                        .ok()
                }
                Some(GrantHolder::Thread { thread_id, .. }) => thread_uri(conn, &thread_id).await,
                _ => None,
            };
            let bucket_thread = match bucket_thread {
                Some(thread_id) => thread_uri(conn, &thread_id).await,
                None => None,
            };
            // WHY: a bucket that is gone has no name to show, so no lasting approval is
            // offered for a place the operator could not check.
            let bucket_name = match bucket_id {
                Some(bucket_id) => match conn
                    .query(
                        "SELECT name FROM buckets WHERE id = ?1",
                        cairn_db::turso::params![bucket_id.as_str()],
                    )
                    .await
                {
                    Ok(mut rows) => match rows.next().await {
                        Ok(Some(row)) => row.opt_text(0).ok().flatten(),
                        _ => None,
                    },
                    Err(_) => None,
                },
                None => None,
            };
            Ok(BindingLabels {
                holder,
                bucket_thread,
                bucket_name,
            })
        })
    })
    .await
    .unwrap_or_default()
}

fn grant_verification_binding(
    principal: &cairn_common::authorization::AuthorityPrincipal,
    audience: &cairn_common::authorization::AuthorityAudience,
    constraints: Option<&cairn_common::authorization::AuthorityConstraintSet>,
    scope: &cairn_common::authorization::AuthorityScope,
    lifetime: AuthorityLifetimeKind,
    labels: &BindingLabels,
) -> Result<String, String> {
    if let Some(place) = scope.bucket_place() {
        let unnamed = labels.bucket_name.is_none()
            || labels.bucket_thread.is_none()
            || matches!(
                constraints.and_then(|set| set.holder()),
                Some(
                    cairn_common::standing_grant::GrantHolder::Issue { .. }
                        | cairn_common::standing_grant::GrantHolder::Thread { .. }
                )
            ) && labels.holder.is_none();
        if unnamed {
            return Err(format!(
                "The bucket {} opens could not be named, so a lasting approval cannot say what it \
                 grants. Answer it once, or deny it.",
                if place.path.is_empty() {
                    "this request".to_string()
                } else {
                    format!("path {}", place.display_path())
                }
            ));
        }
    }
    let mut binding = who_binding(principal, audience, constraints, lifetime, labels)?;
    if let Some(place) = scope.bucket_place() {
        let append = constraints.is_some_and(|set| {
            set.constraints.iter().any(|constraint| {
                matches!(
                    constraint,
                    cairn_common::authorization::AuthorityConstraint::MutationModes { modes }
                        if modes == &[cairn_common::authorization::AuthorityMutation::Create]
                )
            })
        });
        let mode = match scope.action {
            cairn_common::authorization::AuthorityAction::Read => "read",
            _ if append => "append (create only)",
            _ => "write",
        };
        let (name, thread) = (
            labels.bucket_name.as_deref().unwrap_or_default(),
            labels.bucket_thread.as_deref().unwrap_or_default(),
        );
        binding.push_str(&format!("; {mode} in bucket {name} of {thread}"));
        if !place.path.is_empty() {
            binding.push_str(&format!(" at {}", place.display_path()));
        }
    }
    Ok(binding)
}

fn who_binding(
    principal: &cairn_common::authorization::AuthorityPrincipal,
    audience: &cairn_common::authorization::AuthorityAudience,
    constraints: Option<&cairn_common::authorization::AuthorityConstraintSet>,
    lifetime: AuthorityLifetimeKind,
    labels: &BindingLabels,
) -> Result<String, String> {
    if lifetime == AuthorityLifetimeKind::Standing {
        use cairn_common::standing_grant::GrantHolder;
        if let Some(holder) = constraints.and_then(|set| set.holder()) {
            let label = |id: &str| labels.holder.clone().unwrap_or_else(|| id.to_string());
            return Ok(match holder {
                GrantHolder::Issue { issue_id, .. } => {
                    format!("runs of issue {} until it resolves", label(issue_id))
                }
                GrantHolder::Thread { thread_id, .. } => {
                    format!("runs acting for thread {}", label(thread_id))
                }
                GrantHolder::Run { run_id, .. } => format!("run {run_id}"),
                GrantHolder::Project { project_id } => {
                    format!("every run in project {}", label(project_id))
                }
            });
        }
    }
    if lifetime != AuthorityLifetimeKind::Standing {
        let run = principal
            .run_id
            .as_deref()
            .ok_or("The grant names no requesting run")?;
        let subject = principal
            .node_uri
            .as_deref()
            .or(principal.agent_id.as_deref());
        return Ok(match subject {
            Some(subject) => format!("{subject} in run {run}"),
            None => format!("run {run}"),
        });
    }
    let actor = match principal.actor.as_ref() {
        None => "any caller".to_owned(),
        Some(PrincipalRef::Human {
            issuer,
            subject,
            organization,
        }) => match organization {
            Some(org) => format!("{subject} from {issuer} ({org})"),
            None => format!("{subject} from {issuer}"),
        },
        Some(PrincipalRef::Machine { device_id }) => format!("machine {device_id}"),
        Some(PrincipalRef::External {
            provider,
            namespace,
            id,
        }) => {
            format!("{provider}/{namespace}/{id}")
        }
        Some(PrincipalRef::Agent { .. }) => {
            return Err("A standing grant cannot bind an agent appearance".into());
        }
    };
    let place = match audience.project_id.as_deref() {
        Some(project) => format!("project {project}"),
        None => format!("workspace {}", audience.workspace_id),
    };
    let mut binding = format!("{actor} in {place}");
    if let Some(executor) = audience.executor_id.as_deref() {
        binding.push_str(&format!(" on executor {executor}"));
    }
    if let Some(device) = audience.device_id.as_deref() {
        binding.push_str(&format!(" on device {device}"));
    }
    Ok(binding)
}

#[cfg(test)]
#[test]
fn verification_label_follows_the_grants_actual_actor_binding() {
    use cairn_common::authorization::{AuthorityAudience, AuthorityPrincipal};

    let mut principal = AuthorityPrincipal {
        run_id: Some("run-1".into()),
        node_uri: Some("cairn://p/demo/1/1/builder".into()),
        ..Default::default()
    };
    let mut audience = AuthorityAudience::workspace("desk");
    let labels = BindingLabels::default();
    let scope = cairn_common::authorization::AuthorityScope::new(
        cairn_common::authorization::AuthorityPlace::Project {
            project_id: "demo".into(),
        },
        cairn_common::authorization::AuthorityAction::Write,
    );
    let bind = |principal: &AuthorityPrincipal,
                audience: &AuthorityAudience,
                constraints: Option<&cairn_common::authorization::AuthorityConstraintSet>,
                scope: &cairn_common::authorization::AuthorityScope,
                lifetime,
                labels: &BindingLabels| {
        grant_verification_binding(principal, audience, constraints, scope, lifetime, labels)
            .unwrap()
    };
    for lifetime in [AuthorityLifetimeKind::Turn, AuthorityLifetimeKind::Session] {
        assert_eq!(
            bind(&principal, &audience, None, &scope, lifetime, &labels),
            "cairn://p/demo/1/1/builder in run run-1",
        );
    }
    let standing = AuthorityLifetimeKind::Standing;
    assert_eq!(
        bind(&principal, &audience, None, &scope, standing, &labels),
        "any caller in workspace desk",
    );
    audience.project_id = Some("demo".into());
    principal.actor = Some(PrincipalRef::Machine {
        device_id: "mac".into(),
    });
    assert_eq!(
        bind(&principal, &audience, None, &scope, standing, &labels),
        "machine mac in project demo",
    );

    use cairn_common::authorization::{AuthorityConstraint, AuthorityConstraintSet};
    use cairn_common::standing_grant::GrantHolder;
    let held = |holder| AuthorityConstraintSet::new(vec![AuthorityConstraint::Holder { holder }]);
    let unbound = AuthorityPrincipal::default();
    let lease = held(GrantHolder::Thread {
        project_id: "demo".into(),
        thread_id: "t-1".into(),
    });
    let thread_label = BindingLabels {
        holder: Some("cairn://p/demo/t/storage".into()),
        ..Default::default()
    };
    assert_eq!(
        bind(
            &unbound,
            &audience,
            Some(&lease),
            &scope,
            standing,
            &thread_label
        ),
        "runs acting for thread cairn://p/demo/t/storage",
    );
    let place =
        cairn_common::bucket_place::BucketPlace::new("demo", "t-1", "b", vec!["runs".into()])
            .unwrap();
    let mut issue = held(GrantHolder::Issue {
        project_id: "demo".into(),
        issue_id: "i-1".into(),
        under_thread: None,
    });
    let issue_labels = BindingLabels {
        holder: Some("cairn://p/demo/9612".into()),
        bucket_thread: Some("cairn://p/demo/t/storage".into()),
        bucket_name: Some("runs".into()),
    };
    let unnamed = grant_verification_binding(
        &unbound,
        &audience,
        Some(&issue),
        &place.scope(cairn_common::authorization::AuthorityAction::Read),
        standing,
        &BindingLabels {
            bucket_name: None,
            ..issue_labels.clone()
        },
    )
    .unwrap_err();
    assert!(unnamed.contains("could not be named"), "{unnamed}");
    let read = bind(
        &unbound,
        &audience,
        Some(&issue),
        &place.scope(cairn_common::authorization::AuthorityAction::Read),
        standing,
        &issue_labels,
    );
    assert_eq!(
        read,
        "runs of issue cairn://p/demo/9612 until it resolves; read in bucket runs of cairn://p/demo/t/storage at runs"
    );
    issue.constraints.push(AuthorityConstraint::MutationModes {
        modes: vec![cairn_common::authorization::AuthorityMutation::Create],
    });
    let append = bind(
        &unbound,
        &audience,
        Some(&issue),
        &place.scope(cairn_common::authorization::AuthorityAction::Write),
        standing,
        &issue_labels,
    );
    assert!(
        append.ends_with("append (create only) in bucket runs of cairn://p/demo/t/storage at runs")
    );
    for summary in [read, append] {
        assert!(!summary.contains("any caller"), "{summary}");
    }
}

#[doc(hidden)]
pub async fn get_permission_request_record(
    db: &LocalDb,
    request_id: &str,
) -> DbResult<PermissionRequestRecord> {
    let request_id = request_id.to_string();
    db.read(|conn| {
        let request_id = request_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "
                    SELECT id, run_id, tool_use_id, tool_name, tool_input, status, response, created_at
                    FROM permission_requests
                    WHERE id = ?1
                    LIMIT 1
                    ",
                    params![request_id.as_str()],
                )
                .await?;
            rows.next()
                .await?
                .map(|row| PermissionRequestRecord::from_row(&row))
                .transpose()?
                .ok_or_else(|| DbError::Row(format!("permission request not found: {request_id}")))
        })
    })
    .await
}

pub async fn record_permission_response(
    db: &LocalDb,
    request_id: &str,
    status: &str,
    response_json: &str,
    responded_at: i32,
) -> DbResult<PermissionResponseResume> {
    record_permission_response_with(
        db,
        request_id,
        status,
        response_json,
        responded_at,
        None,
        None,
    )
    .await
}

async fn record_permission_response_with(
    db: &LocalDb,
    request_id: &str,
    status: &str,
    response_json: &str,
    responded_at: i32,
    snapshot_write: Option<(String, String)>,
    receipt: Option<cairn_db::models::ResolutionReceipt>,
) -> DbResult<PermissionResponseResume> {
    let request_id = request_id.to_string();
    let status = status.to_string();
    let response_json = response_json.to_string();
    let resume = db
        .write(|conn| {
            let request_id = request_id.clone();
            let status = status.clone();
            let response_json = response_json.clone();
            let snapshot_write = snapshot_write.clone();
            let receipt = receipt.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        concat!(
                            "SELECT pr.run_id, r.issue_id, pr.turn_id, r.session_id, r.job_id, pr.status,
                                    pr.response, ",
                            cairn_db::permission_owns_wait_sql!(),
                            " FROM permission_requests pr JOIN runs r ON pr.run_id = r.id
                              WHERE pr.id = ?1 LIMIT 1"
                        ),
                        params![request_id.as_str()],
                    )
                    .await?;
                let row = rows.next().await?.ok_or_else(|| {
                    DbError::Row(format!("permission request not found: {request_id}"))
                })?;
                let run_id = row.text(0)?;
                let issue_id = row.opt_text(1)?;
                let session_id = row.opt_text(3)?;
                let job_id = row.opt_text(4)?;
                let current_status = row.text(5)?;
                let withdrawn_notice = (current_status == "withdrawn").then(|| {
                    withdrawn_notice(withdrawn_cause(row.opt_text(6).ok().flatten().as_deref()))
                });
                // WHY: a crossing raised in the warm-reuse window stored a NULL turn; recover
                // `jobs.current_turn_id` as predecessor or the run parks forever. Gated on job
                // ownership: an unowned request legitimately has no turn.
                let owns_wait = row.i64(7)? != 0;
                let predecessor_turn_id = match (owns_wait, row.opt_text(2)?) {
                    (false, _) => None,
                    (true, Some(turn_id)) => Some(turn_id),
                    (true, None) => match job_id.as_deref() {
                        Some(owning_job_id) => {
                            let mut turn_rows = conn
                                .query(
                                    "SELECT current_turn_id FROM jobs WHERE id = ?1 LIMIT 1",
                                    params![owning_job_id],
                                )
                                .await?;
                            let recovered = match turn_rows.next().await? {
                                Some(turn_row) => turn_row.opt_text(0)?,
                                None => None,
                            };
                            if recovered.is_some() {
                                log::warn!(
                                    "permission {request_id}: stored turn_id was NULL; \
                                     recovered predecessor from jobs.current_turn_id \
                                     (warm-reuse race, cairn-2123)"
                                );
                            }
                            recovered
                        }
                        None => None,
                    },
                };

                let duplicate = if current_status != "pending" {
                    true
                } else {
                    conn.execute(
                        "
                        UPDATE permission_requests
                        SET status = ?2, response = ?3, responded_at = ?4,
                            turn_id = COALESCE(turn_id, ?5)
                        WHERE id = ?1 AND status = 'pending'
                        ",
                        params![
                            request_id.as_str(),
                            status.as_str(),
                            response_json.as_str(),
                            responded_at,
                            predecessor_turn_id.as_deref()
                        ],
                    )
                    .await?
                        == 0
                };
                if !duplicate {
                    if let Some(receipt) = receipt {
                        conn.execute(
                            "UPDATE permission_requests SET resolution_id = ?2, resolution_surface = ?3,
                             resolution_provider = ?4, resolution_conversation = ?5, resolution_actor = ?6
                             WHERE id = ?1",
                            params![request_id.as_str(), receipt.id, receipt.surface, receipt.provider, receipt.conversation, receipt.actor],
                        ).await?;
                    }
                    let _ = cairn_db::stored_status::notifications::permission_closed(
                        conn,
                        &request_id,
                        i64::from(responded_at),
                    )
                    .await?;
                    if let Some((execution_id, snapshot_json)) = snapshot_write.as_ref() {
                        conn.execute(
                            "UPDATE executions SET snapshot = ?1 WHERE id = ?2",
                            params![snapshot_json.as_str(), execution_id.as_str()],
                        )
                        .await?;
                    }
                    crate::transitions::outcome::recompute_run_attention_conn(
                        conn,
                        job_id.as_deref(),
                        issue_id.as_deref(),
                    )
                    .await?;
                }

                let successor = match (duplicate, predecessor_turn_id.as_deref()) {
                    (false, Some(predecessor)) => Some(
                        ensure_host_wait_successor_conn(
                            conn,
                            &run_id,
                            predecessor,
                            HostWaitKind::Permission,
                        )
                        .await?,
                    ),
                    _ => None,
                };
                if let Some(HostWaitSuccessor::Successor { turn_id, .. }) = successor.as_ref() {
                    conn.execute(
                        "UPDATE permission_requests SET successor_turn_id = ?2 WHERE id = ?1",
                        params![request_id.as_str(), turn_id.as_str()],
                    )
                    .await?;
                }

                Ok(PermissionResponseResume {
                    run_id,
                    session_id,
                    issue_id,
                    predecessor_turn_id,
                    successor,
                    job_id,
                    duplicate,
                    withdrawn_notice,
                })
            })
        })
        .await?;

    Ok(resume)
}

fn is_codex_mcp_elicitation_request(record: &PermissionRequestRecord) -> bool {
    serde_json::from_str::<serde_json::Value>(&record.tool_input)
        .ok()
        .and_then(|params| {
            params
                .get("_meta")
                .and_then(|v| v.as_object())
                .and_then(|meta| meta.get("codex_approval_kind"))
                .and_then(|v| v.as_str())
                .map(|kind| kind == "mcp_tool_call")
        })
        .unwrap_or(false)
}

fn permission_request_granted_tool_name(record: &PermissionRequestRecord) -> Option<String> {
    if is_codex_mcp_elicitation_request(record) {
        serde_json::from_str::<serde_json::Value>(&record.tool_input)
            .ok()
            .and_then(|params| extract_codex_mcp_elicitation_cairn_tool_name(&params))
    } else {
        Some(record.tool_name.clone())
    }
}

fn extract_codex_mcp_elicitation_cairn_tool_name(params: &serde_json::Value) -> Option<String> {
    if params.get("serverName").and_then(|v| v.as_str()) != Some("cairn") {
        return None;
    }
    let tool_name = params
        .get("toolName")
        .and_then(|v| v.as_str())
        .or_else(|| {
            params
                .get("_meta")
                .and_then(|v| v.as_object())
                .and_then(|meta| meta.get("toolName").or_else(|| meta.get("tool_name")))
                .and_then(|v| v.as_str())
        })
        .or_else(|| {
            params
                .get("message")
                .and_then(|v| v.as_str())
                .and_then(|message| {
                    let marker = "run tool \"";
                    let start = message.find(marker)? + marker.len();
                    let tail = &message[start..];
                    let end = tail.find('"')?;
                    Some(&tail[..end])
                })
        })?;
    Some(format!("mcp__cairn__{tool_name}"))
}

#[doc(hidden)]
pub fn build_codex_permission_response(
    tool_name: &str,
    tool_input_json: &str,
    behavior: &str,
) -> serde_json::Value {
    if tool_name == "codex/permissions" {
        let requested_permissions = serde_json::from_str::<serde_json::Value>(tool_input_json)
            .ok()
            .and_then(|input| input.get("permissions").cloned())
            .unwrap_or_else(|| serde_json::json!({}));
        let scope = "turn";
        let permissions = if behavior == "deny" {
            serde_json::json!({})
        } else {
            requested_permissions
        };
        serde_json::json!({ "permissions": permissions, "scope": scope })
    } else if tool_name == "codex/mcp_server_elicitation" {
        build_codex_mcp_elicitation_response(tool_input_json, behavior)
    } else {
        let decision = match behavior {
            "deny" => "decline",
            _ => "accept",
        };
        serde_json::json!({ "decision": decision })
    }
}

#[doc(hidden)]
pub fn build_codex_mcp_elicitation_response(
    tool_input_json: &str,
    behavior: &str,
) -> serde_json::Value {
    let _ = tool_input_json;
    let meta = serde_json::Value::Null;
    let action = match behavior {
        "deny" => "decline",
        _ => "accept",
    };
    serde_json::json!({ "action": action, "content": null, "_meta": meta })
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    pub async fn test_orchestrator() -> Orchestrator {
        let root = tempfile::tempdir().unwrap().keep();
        let db_path = root.join("test.db");
        let local = LocalDb::open_migrated_for_test(db_path).await.unwrap();
        let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let db = Arc::new(DbState::new(Arc::new(local), search));
        Orchestrator::builder(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    pub async fn seed_allow_all_permission(orch: &Orchestrator) {
        seed_permission_lineage(orch).await;
        orch.db
            .local
            .execute_script(
                "
                INSERT INTO permission_requests(
                    id, run_id, tool_use_id, tool_name, tool_input, status, created_at, job_id, uri_segment
                ) VALUES (
                    'perm-request-1','run-1','tool-1','mcp__cairn__read','{}','pending',1,'job-1','perm-1'
                );
                "
                .to_string(),
            )
            .await
            .unwrap();
    }

    pub async fn seed_permission_lineage(orch: &Orchestrator) {
        let snapshot = serde_json::json!({
            "recipe": {
                "id": "recipe-1",
                "name": "Recipe",
                "description": null,
                "trigger": "manual",
                "nodes": [],
                "edges": []
            },
            "agents": {
                "agent-1": {
                    "id": "agent-1",
                    "name": "Agent",
                    "description": "Agent",
                    "prompt": "prompt",
                    "tools": [],
                    "disallowedTools": null,
                    "skills": null,
                    "fence": "ask"
                },
                "agent-parent": {
                    "id": "agent-parent",
                    "name": "Parent",
                    "description": "Parent",
                    "prompt": "prompt",
                    "tools": ["read"],
                    "disallowedTools": null,
                    "skills": null,
                    "fence": "allow"
                }
            },
            "skills": {},
            "triggerContext": {
                "issueId": "issue-1",
                "projectId": "project-1",
                "triggerType": "manual"
            },
            "delegatedPackets": [],
            "createdAt": 1
        })
        .to_string()
        .replace('\'', "''");
        orch.db
            .local
            .execute_script(format!(
                "
                INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws','Workspace',1,1);
                INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('project-1','ws','Project','prj','/tmp/project',1,1);
                INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
                 VALUES ('issue-1','project-1',1,'Issue','active','active','none',1,1);
                INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
                 VALUES ('execution-1','recipe-1','issue-1','project-1','running',1,1,'{snapshot}');
                INSERT INTO jobs(
                    id, execution_id, recipe_node_id, issue_id, project_id, status,
                    agent_config_id, node_name, uri_segment, created_at, updated_at
                ) VALUES (
                    'job-parent','execution-1','node-parent','issue-1','project-1','running',
                    'agent-parent','Parent','parent',1,1
                );
                INSERT INTO sessions(id, job_id, backend, status, created_at, updated_at)
                 VALUES ('session-parent','job-parent','claude','active',1,1);
                INSERT INTO runs(id, issue_id, project_id, job_id, session_id, status, created_at, updated_at)
                 VALUES ('run-parent','issue-1','project-1','job-parent','session-parent','running',1,1);
                INSERT INTO jobs(
                    id, execution_id, recipe_node_id, issue_id, project_id, status,
                    agent_config_id, node_name, uri_segment, parent_job_id, created_at, updated_at
                ) VALUES (
                    'job-1','execution-1','node-1','issue-1','project-1','running',
                    'agent-1','Agent','agent','job-parent',1,1
                );
                INSERT INTO runs(id, issue_id, project_id, job_id, status, created_at, updated_at)
                 VALUES ('run-1','issue-1','project-1','job-1','running',1,1);
                "
            ))
            .await
            .unwrap();
    }

    pub fn desktop_approval() -> OperatorApproval {
        use cairn_common::identity::{
            Address, AppearanceEvidence, CredentialRef, VerificationMethod, VerificationRecord,
            VerificationStatus, VerificationStrength,
        };
        let actor = PrincipalRef::Machine {
            device_id: "test-device".to_string(),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::DesktopCredential,
            VerificationStatus::Verified,
            None,
            None,
            None,
            Some(CredentialRef::new("desktop_operator_credential").unwrap()),
            VerificationStrength::new("local_shared_secret").unwrap(),
            1,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedDesktop,
            Address::Desktop {
                device_id: "test-device".to_string(),
            },
            verification,
            1,
            None,
        )
        .unwrap();
        let snapshot = AppearanceSnapshot::new(actor.clone(), evidence, Vec::new(), None).unwrap();
        OperatorApproval::authenticated(actor, snapshot).unwrap()
    }

    pub async fn seed_two_sessions(orch: &Orchestrator) {
        orch.db
            .local
            .execute_script(
                "
                INSERT INTO sessions(id, job_id, backend, status, created_at, updated_at)
                 VALUES ('session-a','job-1','claude','active',1,1);
                UPDATE runs SET session_id = 'session-a' WHERE id = 'run-1';
                "
                .to_string(),
            )
            .await
            .unwrap();
    }
}
