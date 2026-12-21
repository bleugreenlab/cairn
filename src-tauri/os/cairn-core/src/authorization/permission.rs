//! Permission request handling for the worktree fence and Codex prompts.
//!
//! A pending request is stored in `permission_requests`, an event is emitted for
//! the frontend, and the run waits (blocking) for the user to approve or deny via
//! the Orchestrator's `permission_responses` broadcast channel. The worktree
//! fence routes its crossings through [`await_permission_decision`]; an allow
//! re-executes the originating verb with the grant in place. Codex tool prompts
//! resolve through the same store/respond machinery via
//! [`resolve_permission_request`].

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

/// The two refusals below are terminal until an operator acts, so they are
/// minted in the vocabulary the ask ledger's retry machinery reads
/// ([`crate::channels::ledger::OPERATOR_PENDING_REFUSAL`]). A refusal that says
/// what kind of failure it is spares every caller from deciding by re-reading
/// prose — which is how a sweep came to retry a settled decision forever
/// (CAIRN-4364).
use crate::channels::ledger::OPERATOR_PENDING_REFUSAL;

/// Outcome of [`await_permission_decision`].
pub(crate) enum PermissionWait {
    /// Answered within the inline budget; carries the response JSON verbatim
    /// (Claude/Codex permission schema for tool prompts, `{behavior}` for a
    /// fence crossing). The successor turn has been started.
    Decided(String),
    /// Inline budget expired or the channel closed; the run was durably
    /// suspended (no auto-deny). Resume continues from the real answer.
    Suspended,
    /// The prompt could not be persisted, so no answerable request exists. This
    /// fails the operation closed without pretending that a human denied it.
    Unavailable(String),
    /// The handoff that would have carried the answer closed before the inline
    /// budget, so the request was withdrawn: nothing was parked, and a later
    /// answer replays nothing.
    Withdrawn(WithdrawalCause),
}

/// Seams for tests that must place a withdrawal at an exact point in an
/// answer's path.
pub(crate) mod test_hooks {
    #[cfg(test)]
    thread_local! {
        static EARLY_WITHDRAWN_READ_MISSES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    /// Make the resolver's first read behave as though it ran before the
    /// withdrawal committed, so the record transaction is what catches it.
    #[cfg(test)]
    pub(crate) fn miss_early_withdrawn_read(miss: bool) {
        EARLY_WITHDRAWN_READ_MISSES.with(|cell| cell.set(miss));
    }

    pub(super) fn early_withdrawn_read_misses() -> bool {
        #[cfg(test)]
        {
            EARLY_WITHDRAWN_READ_MISSES.with(|cell| cell.get())
        }
        #[cfg(not(test))]
        {
            false
        }
    }
}

pub fn recovered_permission_answer(
    decision: PermissionDecision,
    provenance: &crate::channels::ledger::AskResolution,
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

struct InlinePermissionAnswer {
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

/// Live inline waiters that own their answer's delivery, keyed by what the
/// resolver can name: a fenced batch's exact request id, or an authority
/// card's tool call ([`call_waiter_key`]), which a superseding card keeps.
///
/// Delivery and the waiter's departure are one handoff under the lock: a
/// resolver whose [`PermissionWaiters::deliver`] succeeds has handed the
/// answer to the waiter, and one whose delivery fails knows the waiter has
/// relinquished and owns the durable resume itself.
#[derive(Default)]
pub(crate) struct PermissionWaiters(
    std::sync::Mutex<
        std::collections::HashMap<String, tokio::sync::oneshot::Sender<InlinePermissionAnswer>>,
    >,
);

/// The key an authority card's live waiter registers under: its tool call.
/// `None` for a call with no tool-use id, which keeps waiting on the
/// broadcast alone.
fn call_waiter_key(run_id: &str, tool_use_id: &str) -> Option<String> {
    (!tool_use_id.is_empty()).then(|| format!("call\u{0}{run_id}\u{0}{tool_use_id}"))
}

impl PermissionWaiters {
    fn register(&self, id: String) -> PermissionWaiter<'_> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        self.0.lock().unwrap().insert(id.clone(), sender);
        PermissionWaiter {
            waiters: self,
            id,
            receiver,
        }
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.0.lock().unwrap().is_empty()
    }

    fn deliver(&self, id: &str, answer: InlinePermissionAnswer) -> bool {
        // Send inside the critical section: a budget expiry that loses the
        // removal race must see the answer in its receiver before returning.
        self.0
            .lock()
            .unwrap()
            .remove(id)
            .is_some_and(|sender| sender.send(answer).is_ok())
    }
}

struct PermissionWaiter<'a> {
    waiters: &'a PermissionWaiters,
    id: String,
    receiver: tokio::sync::oneshot::Receiver<InlinePermissionAnswer>,
}

impl PermissionWaiter<'_> {
    fn relinquish(&mut self) -> Option<InlinePermissionAnswer> {
        self.waiters.0.lock().unwrap().remove(&self.id);
        self.receiver.try_recv().ok()
    }
}

impl Drop for PermissionWaiter<'_> {
    fn drop(&mut self) {
        self.waiters.0.lock().unwrap().remove(&self.id);
    }
}

/// Shared suspend primitive for permission requests — the legacy tool prompt and
/// the worktree fence both route through here.
///
/// Inserts a `permission_requests` row stamped with the owning `job_id` and a
/// stable per-node `uri_segment` (`perm-N`), yields the current turn, emits the
/// frontend events + attention fact, then waits a short inline budget on the
/// `permission_responses` broadcast. On a fast answer it starts the successor
/// turn and returns [`PermissionWait::Decided`] with the response JSON verbatim.
/// On expiry or channel close it durably suspends the run (no auto-deny) and
/// returns [`PermissionWait::Suspended`]; the answer arrives later via the UI or
/// the `permissions` resource and a successor turn resumes the run.
///
/// A [`Handoff::Watched`] wait whose handoff closes first is withdrawn instead
/// ([`PermissionWait::Withdrawn`]), and is never parked: the suspend marker
/// would have nowhere to go, and parking would interrupt a turn that was told
/// something else.
pub(crate) async fn await_permission_decision(
    orch: &Orchestrator,
    run_id: &str,
    tool_use_id: &str,
    tool_name: &str,
    tool_input: &serde_json::Value,
    mut handoff: Handoff,
) -> PermissionWait {
    // A service run has no turn to yield and nobody to answer: a prompt one
    // would raise is refused at once (fail closed), and its call fails with it.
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
    // A JavaScript cell's child call is answered to its cell, never to a
    // resumed turn, so its wait is withdrawn rather than parked; one with no
    // room left files no card that nobody could answer in time.
    let inline_child = crate::callback::delivery::serving_inline_child();
    if inline_child && crate::callback::delivery::inline_wait_budget(handoff.budget()).is_zero() {
        return PermissionWait::Withdrawn(WithdrawalCause::InlineDeadline);
    }
    let services = &orch.services;
    // Intrinsic prefixing (CAIRN-2210): a team run's permission_request is FK'd to
    // a replica-resident run, so its id must carry the run's team prefix or the
    // response path's routing_db_for_id would fail-close. Inherit the run's scope.
    let request_id = ids::mint_child(run_id);
    let now = chrono::Utc::now().timestamp() as i32;
    // Capture the live turn from the process. During the warm-reuse race window
    // this can be None even though the job's turn is already DB-visible
    // (CAIRN-2123); the closure below falls back to jobs.current_turn_id for a
    // job-owned request so the stored row never carries turn_id = NULL when the
    // turn is recoverable. The resume-time fallback in record_permission_response
    // is the load-bearing recovery; this is defensive at capture time.
    let process_turn_id = orch.process_state.get_current_turn_id(run_id);
    let tool_input_json = serde_json::to_string(tool_input).unwrap_or_default();
    let batch_crossing = parse_crossing_detail(&tool_input_json)
        .as_ref()
        .is_some_and(CrossingDetail::is_batch);
    let mut batch_wait =
        batch_crossing.then(|| orch.permission_waiters.register(request_id.clone()));
    // An authority card can be superseded by a fresh card for the same call
    // while this waits, so its waiter registers under the call: the answer to
    // whichever card owns the call is handed to it, or, once it has
    // relinquished, resumed durably by the resolver.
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
                // Owning node job for this run; None when the run has no job.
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

                // CAIRN-2123: prefer the live process turn; when it is absent
                // (the warm-reuse `Busy`-without-turn window) fall back to the
                // job's persisted turn so a job-owned request never stores
                // turn_id = NULL while the turn is recoverable. Project-chat runs
                // (no owning job) legitimately have no turn and keep None.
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

                // Stable per-node ordinal: count this node's existing requests.
                // Only assigned when the request is owned by a job (addressable).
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

                // The permission row is now the durable owner of this exact tool
                // call. Retire an outer run-batch wait in the same transaction so
                // no serialization order can leave two continuation owners.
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

    // The handoff may have closed while the row was being stored.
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

    // Mark process as awaiting host (NOT GC-safe while holding continuation)
    if let Some(ref turn_id) = current_turn_id {
        orch.process_state.yield_for_host(run_id, turn_id);
    }
    // The suspension below parks only this exact yielded turn, never whatever
    // the process serves when the budget expires.
    let turn_owner = current_turn_id
        .as_deref()
        .and_then(|turn_id| orch.process_state.capture_turn_owner(run_id, turn_id));

    // Emit event for frontend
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
    // Parks before the host could answer the call at its own deadline.
    let budget = tokio::time::sleep(crate::callback::delivery::inline_wait_budget(
        handoff.budget(),
    ));
    tokio::pin!(budget);
    enum Woke {
        Answer(Result<InlinePermissionAnswer, &'static str>),
        Budget,
        Closed(WithdrawalCause),
    }
    // The request this wait answers. A drifted card is superseded by a fresh
    // card for the same call ([`REPLACED_BY_KEY`]); the wait follows it, so the
    // replacement's answer reaches the one consumer of this call.
    let mut waiting_on = request_id.clone();
    // An answer that is already here wins over everything else.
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
                        // The replacement answers the same call, so its answer
                        // arrives through the call's registration; only the
                        // card a park would name moves.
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
    // Leave the registration before deciding to park or withdraw: an answer
    // delivered first is taken here, and one recorded afterwards finds no
    // waiter, so its resolver resumes the run durably.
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
    // Closure never suspends. Re-read it on every path that would, so a
    // handoff that closed in the same instant as the budget is not parked.
    let woke = match woke {
        Woke::Answer(Err(_)) | Woke::Budget => match handoff.observed() {
            Some(cause) => Woke::Closed(cause.into()),
            None => woke,
        },
        woke => woke,
    };
    // Nor does a JavaScript cell's child call: its cell is the only party
    // waiting, and a resumed turn would deliver the answer to the outer call.
    let woke = match woke {
        Woke::Answer(Err(_)) | Woke::Budget if inline_child => {
            Woke::Closed(WithdrawalCause::InlineDeadline)
        }
        woke => woke,
    };
    cell_withdrawal.armed = None;
    // About to park: name the card that owns this call now, which a
    // supersession the wait never heard about may have moved.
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
            // The answer recorded its pending successor before sending the reply; the inline waiter is the one owner
            // that starts it, because this process continues the provider turn.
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
            // Inline budget expired: durably suspend (no auto-deny). The request
            // stays pending and is answerable whenever via the UI or the
            // `permissions` resource; a successor turn resumes the run.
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

/// [`await_permission_for_test`] with the decided answer's response JSON, so a
/// test can tell which answer reached which wait.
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

/// File the card for a move of another thread's entry. There is no own slot
/// to hold meanwhile, so nothing is reordered and the card commits alone.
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

/// Tell the thread whose entry another thread moved, once the operator's
/// approval is applied: one passive line at its session's next boundary. A
/// failure to tell is logged and never undoes the move.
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

/// The card that must commit together with its own-slot fallback.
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

/// The answer a stored permission response carries, in the words the agent is
/// told: `allow`, `deny`, or `answered` for a shape that names neither.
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

/// The act a prompt asked about, as its card summarized it: an authority
/// request's or a fence crossing's system-rendered summary, else the tool.
fn prompt_subject(tool_name: &str, tool_input: &serde_json::Value) -> String {
    tool_input
        .get("summary")
        .or_else(|| tool_input.pointer("/authority/summary"))
        .and_then(serde_json::Value::as_str)
        .map(|summary| format!("`{tool_name}`: {summary}"))
        .unwrap_or_else(|| format!("`{tool_name}`"))
}

/// What the job is told when an answer arrived for a call that could no longer
/// take it. An authority `once` allow minted a grant bound to the exact act and
/// this run, which an identical reissue from this run spends without asking; a
/// fence `once` allow held only for the gone call, so a reissue asks again.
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

/// Deliver [`unperformed_answer_notice`] to the job that asked, once (it is
/// queued under the permission request's id, so a second delivery of the same
/// answer adds nothing), and say whether it was: the sentence that ends the
/// lost call's reply.
pub(crate) async fn tell_job_of_unperformed_answer(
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

/// Withdraws a JavaScript cell's child permission request whose wait was
/// dropped before it settled: the cell was cancelled or ran out of time. Left
/// pending, the request would outlive the only party waiting on it, and a late
/// answer would resume the run with the child's result as the outer call's.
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

/// Withdraw the request an inline wait raised, and say so to its caller.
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
                // The durable owner delivers the answer/withdrawal, not this
                // closing callback. Send only the batch control marker.
                return PermissionWait::Suspended;
            }
        }
    }
    match outcome {
        Ok(Withdrawal::Withdrawn { .. }) => PermissionWait::Withdrawn(cause),
        // An answer landed in the same instant. Its own resume carries it, as
        // for any answer that arrives after its inline waiter has gone.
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

/// Emit the attention fact for a pending permission request so the `watch`
/// long-poll learns it without a follow-up read. Best-effort: a
/// missing run context simply wakes the issue.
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
        // Point the fact at the answerable permission segment
        // (`.../permissions/perm-N`) when we know it, so a handler (coordinator,
        // user, or programmatic driver) can go straight to the decision patch
        // with no enumeration read of the collection. It hangs beneath the
        // asking job's own home, so a sub-agent task's (at any depth) resolves
        // under its task path (issue #143). Fall back to the node URI only when
        // the job has no home yet.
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
            // Push the permission to the issue's watchers (CAIRN-1887): a `wake`
            // + `event` push keyed `permission:{issue}`, ref'd to the permission
            // row, excluding the requesting node (self-suspended on its own
            // permission). The typed emit below drives `cairn watch`; the
            // operator's notification center derives its entry from the row.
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
                // CAIRN-1889: actively resume each idle watcher of the permission
                // via the shared resume-ladder primitive (idle -> resume; busy or
                // self-suspended -> no-op).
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

// ============================================================================
// Permission resolution (canonical core)
//
// Moved out of the Tauri command so the cairn-core resource dispatcher can
// resolve a permission without calling up into Tauri. Both the Tauri
// `respond_to_permission` command and the `permissions` resource patch are thin
// callers of `resolve_permission_request`.
// ============================================================================

/// The decision a user (or a `permissions` resource patch) made on a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionDecision {
    Allow,
    Deny,
}

/// Whether a **containment** allow applies once or for the rest of the session.
///
/// This is the fence's concept: a `Session` answer inserts a concrete host path
/// into an in-process grant set for as long as the app runs. It is NOT
/// [`cairn_common::authorization::AuthorityLifetime`], which is a journaled,
/// revocable binding of a named authority scope that survives a restart. The
/// two travel together on [`PermissionAnswer`] and must not be substituted for
/// each other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionScope {
    Once,
    Session,
}

/// An answering surface that carries **no** authority-minting capability.
///
/// Every one of these is reachable without an operator: an agent can patch a
/// node's `permissions` resource, a channel reply arrives from whoever is in
/// the chat, and a remote intent is synced from another client. They are all
/// legal ways to *deny* or *cancel* any prompt, and legal ways to allow a
/// containment crossing, but none of them can approve an authority boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnswerSurface {
    /// A `write` to a node's `permissions` resource — reachable by an agent.
    ResourcePatch,
    /// A reply in an external chat channel.
    ChannelReply,
    /// A remote intent synced from another client.
    RemoteIntent,
    /// An authenticated user whose role is below owner/admin, answering through
    /// the invoke surface.
    ///
    /// They are a real, identified person and may answer anything a prompt
    /// actually asks: deny or cancel any of them, allow a containment crossing.
    /// What they do not carry is the capability to *mint authority*, so an
    /// authority allow is refused by the resolver like any other non-operator
    /// answer. Representing the role shortfall as a surface rather than as an
    /// error is what keeps it from leaking into containment: the check lives
    /// where authority is issued, not across the whole prompt surface.
    NonOperatorInvoke,
    /// An unauthenticated call to the local invoke surface: a runner with no
    /// JWT key, reached without the desktop operator credential.
    ///
    /// This is not an identity and must never be described as one. Anything on
    /// the machine that can open a loopback socket arrives here, including an
    /// agent, which holds the runner URL in its own environment. It answers
    /// containment prompts because local tooling and scripts legitimately do,
    /// and it is journaled as itself so an audit can tell it apart from an
    /// operator answer.
    LocalInvoke,
}

impl AnswerSurface {
    /// Stable issuer tag, recorded on anything this surface produces.
    pub fn as_str(self) -> &'static str {
        match self {
            AnswerSurface::ResourcePatch => "resource_patch",
            AnswerSurface::ChannelReply => "channel_reply",
            AnswerSurface::RemoteIntent => "remote_intent",
            AnswerSurface::NonOperatorInvoke => "non_operator_invoke",
            AnswerSurface::LocalInvoke => "local_invoke",
        }
    }

    /// Reconstruct a non-authoritative answering surface from durable
    /// appearance provenance. Authenticated transports are deliberately not
    /// recoverable from their label alone: recreating an operator answer
    /// requires the original verified [`OperatorApproval`].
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

/// How far an answer's claim to be the operator has actually been checked.
///
/// Closed on purpose, and the two variants are **not** equivalent. Adding one is
/// a deliberate security review, not a string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperatorTransport {
    /// A JWT-authenticated operator with an owner or admin role. The identity
    /// is a verified authentication result about a person.
    AuthenticatedOperator,
    /// The native desktop shell of this install, proven by the desktop operator
    /// credential (`~/.cairn/operator_auth_secret`).
    ///
    /// This is a verified fact about a *process*, not about a person: it says
    /// the answer came through the desktop app rather than from anything else
    /// that can reach loopback. On a default install with no JWT key that is
    /// exactly the distinction that was missing, and the identity it carries is
    /// this machine's device id, which is what the rest of the system already
    /// attributes local work to.
    ///
    /// What backs it is that the credential never enters an agent's
    /// environment, is refused to agent reads and writes by
    /// `authorization::protected`, and is denied to the executor sandbox. Those
    /// are the properties that make this variant mean anything; see
    /// `docs/authorization.md` for what they do and do not establish.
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

/// Proof that an answer came from an **authenticated operator** over a trusted
/// transport. Holding one is the capability to mint an authority grant.
///
/// The fields are private and the only way to build one is
/// [`OperatorApproval::authenticated`], which takes an identity the caller
/// resolved from its own authentication context plus a closed transport tag.
/// Nothing an agent authors reaches it: not an `answered_by` string, not an
/// approver field in a payload, not the requesting agent's identity, not the
/// prompt's own contents. That is the point — "only an operator may expand
/// workspace authority" has to be a property of the type that crosses the
/// resolver boundary, not a string comparison somewhere inside it.
///
/// This is not a cryptographic capability, and in-process Rust cannot make it
/// one: any code in the workspace could call the constructor. What it does
/// guarantee is that doing so is a deliberate, greppable, reviewable act by a
/// caller that must first name an operator identity and a transport — where the
/// previous shape let any caller flip a `&'static str` field.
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

/// Who answered a permission request.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Answerer {
    /// An authenticated operator. The only answerer that can mint authority.
    Operator(Box<OperatorApproval>),
    /// A non-operator surface. Only a verified ancestor may answer; allowing
    /// additionally requires its effective grants and never mints authority.
    Surface(AnswerSurface),
}

/// The issuer tag recorded for an operator answer.
pub const OPERATOR_PROMPT_ISSUER: &str = "operator_prompt";

/// What was answered on a permission request, and by whom.
///
/// One request row can be a fence crossing, a legacy tool prompt, or an
/// authority request, so the answer carries both lifetime concepts and the
/// resolver applies whichever the stored request actually is. Keeping them as
/// separate fields — rather than one overloaded enum — is what stops a
/// containment answer from being read as an authority grant.
///
/// The answerer is private and set at construction. Attribution is therefore
/// derived from the capability the caller actually held, never from a field a
/// caller could set to whatever it wanted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PermissionAnswer {
    pub decision: PermissionDecision,
    /// Containment reuse, for a fence crossing or legacy tool prompt.
    pub scope: PermissionScope,
    /// Authority grant lifetime, for an authority request. `None` falls back to
    /// a single use, which is the narrowest reading of an unspecified answer.
    pub lifetime: Option<AuthorityLifetimeKind>,
    /// Optional absolute expiry (unix seconds) for the minted grant.
    pub expires_at: Option<i64>,
    answerer: Answerer,
    authenticated_appearance: Option<(PrincipalRef, AppearanceSnapshot)>,
    /// Compatibility representation for admitted channel/resource principals.
    /// Structured as provider/namespace/id so it can be wrapped as
    /// `PrincipalRef::External` without a data migration.
    provenance_actor: Option<String>,
    provenance_provider: Option<String>,
    provenance_conversation: Option<String>,
    provenance_resolution_id: Option<String>,
    /// Also turn off the requesting agent's containment fence, in the same
    /// transaction that records this answer. Only [`PermissionAnswer::allow_all`]
    /// sets it, and that constructor requires the operator capability.
    allow_all: bool,
    /// A deny's reason or workaround, delivered to the requesting agent with
    /// the refusal. The ledger stores who answered and what, not this text, so
    /// it rides only on the answer its own caller executes.
    note: Option<String>,
}

impl PermissionAnswer {
    /// An operator's "Allow all": allow this crossing and turn off the
    /// requesting agent's containment fence for the rest of the run. The fence
    /// write rides in the transaction that records the answer, so it lands if
    /// and only if the answer is accepted; a request withdrawn first changes
    /// nothing (see [`plan_allow_all`]).
    pub fn allow_all(approval: OperatorApproval) -> Self {
        let mut answer = Self::from_operator(PermissionDecision::Allow, approval);
        answer.allow_all = true;
        answer
    }

    /// An answer from an authenticated operator.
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

    /// An answer from a surface that holds no operator capability.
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

    /// Attach a deny's reason or workaround. Only a deny delivers it; the
    /// `permissions` resource refuses one on an allow.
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

    /// Set the **containment** reuse scope (fence crossing / legacy tool prompt).
    pub fn with_containment_scope(mut self, scope: PermissionScope) -> Self {
        self.scope = scope;
        self
    }

    /// Set the **authority** grant lifetime an allow would mint.
    pub fn with_lifetime(mut self, lifetime: Option<AuthorityLifetimeKind>) -> Self {
        self.lifetime = lifetime;
        self
    }

    pub fn with_expiry(mut self, expires_at: Option<i64>) -> Self {
        self.expires_at = expires_at;
        self
    }

    /// The operator capability this answer carries, if any. An authority allow
    /// is accepted only when this is `Some`.
    pub fn operator_approval(&self) -> Option<&OperatorApproval> {
        match &self.answerer {
            Answerer::Operator(approval) => Some(approval),
            Answerer::Surface(_) => None,
        }
    }

    /// Stable issuer tag for the journal: the real answering surface, never a
    /// relabelling. An agent's resource patch is recorded as `resource_patch`
    /// even when it denies something an operator would also have denied.
    pub fn issuer(&self) -> &'static str {
        match &self.answerer {
            Answerer::Operator(_) => OPERATOR_PROMPT_ISSUER,
            Answerer::Surface(surface) => surface.as_str(),
        }
    }

    /// The approver a grant records. Only ever the authenticated operator
    /// identity — a non-operator answer has no approver, rather than an
    /// unverified name.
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

/// Result of resolving a permission request.
#[derive(Debug)]
pub struct ResolveOutcome {
    /// The request had already been answered.
    pub duplicate: bool,
    /// Owning issue, for status recompute / wake by the caller.
    pub issue_id: Option<String>,
    /// The request was withdrawn before this answer arrived: the answer was
    /// not recorded, nothing was replayed, and no turn was started. Carries
    /// [`withdrawn_notice`], which every answer surface shows verbatim.
    pub withdrawn: Option<String>,
    /// Another answerer's answer had already won the gate, so this one was not
    /// recorded: what won, and whether it has been applied.
    pub prior: Option<PriorAnswer>,
}

/// The answer that had already won when a later one arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PriorAnswer {
    /// The winning answer as the gate stores it: `allow`, `allow_session` or
    /// `deny`.
    pub answer: String,
    /// Who gave it, as [`answerer_label`] words it.
    pub answered_by: String,
    /// Whether its effect has been applied. Until it is, only the answerer who
    /// won may apply it when that answerer is the operator.
    pub applied: bool,
}

impl PriorAnswer {
    fn from_winner(winner: &crate::channels::ledger::AskResolution) -> Self {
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

    /// What the later answerer is told about the permission at `segment`.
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
    winner: &crate::channels::ledger::AskResolution,
) -> Option<AppearanceTransport> {
    serde_json::from_value(serde_json::Value::String(winner.winner_surface.clone())).ok()
}

/// The transports whose answer carries operator authority, which
/// [`AnswerSurface::from_transport`] refuses to rebuild from a stored label.
pub(crate) fn is_operator_transport(transport: AppearanceTransport) -> bool {
    matches!(
        transport,
        AppearanceTransport::AuthenticatedOperator
            | AppearanceTransport::AuthenticatedDesktop
            | AppearanceTransport::CompanionApp
    )
}

/// Whether a later answer from anyone but the winner has nothing left to
/// drive: the winner's effect is applied, or only the operator who gave it can
/// apply it, because operator authority is never rebuilt from a stored label.
/// First answer wins, so a later answer never replaces either.
fn winner_settled_for_a_later_answer(winner: &crate::channels::ledger::AskResolution) -> bool {
    winner.domain_resolved || stored_winner_transport(winner).is_some_and(is_operator_transport)
}

pub(crate) use crate::authorization::handoff::answerer_label;

/// Key naming who denied a fence crossing or authority request, on its
/// structured response.
pub(crate) const DENIED_BY_KEY: &str = "deniedBy";

/// The refusal a requesting agent receives for a denied fence crossing or
/// authority request, rendered from the stored or broadcast response. Every
/// deny site uses it, so the agent learns who refused and, when they said, what
/// to do instead. A response recorded before the denier was stored reads as a
/// plain "Denied".
pub(crate) fn denial_text(subject: &str, response_json: &str) -> String {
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

/// A `permission_requests` row, loaded for resolution.
#[derive(Debug, Clone)]
pub struct PermissionRequestRecord {
    pub id: String,
    pub run_id: String,
    pub tool_use_id: String,
    pub tool_name: String,
    pub tool_input: String,
    pub status: String,
    pub response: Option<String>,
    created_at: i64,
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

/// Detail stored in a fence request's `tool_input`. Its presence distinguishes a
/// worktree-fence crossing (re-execute the verb on allow) from a legacy tool
/// prompt (the decision itself is the result). Carries the originating verb
/// request so the slow-path resume can re-dispatch it with the grant in place.
#[derive(Debug, Clone, serde::Deserialize)]
struct CrossingDetail {
    /// Crossing classification. Required so a legacy `tool_input` never parses
    /// as a crossing by accident, and read at resolution time to tell a
    /// path-scoped crossing from a command-scoped escape.
    kind: String,
    /// The verb to re-dispatch: "read" | "write" | "run" (legacy "change"
    /// still accepted for crossings suspended before the verb rename).
    verb: String,
    /// Canonical key a session grant is recorded under in the requesting run's
    /// session ([`containment_grants::ContainmentGrants`]).
    descriptor: String,
    /// Human-readable crossing summary (used in the deny message).
    summary: String,
    /// The originating verb request, kept intact for item correlation.
    request: McpCallbackRequest,
    /// The exact denied run item. Legacy rows can omit this only when the
    /// original call has exactly one item.
    #[serde(default)]
    item_stream_id: Option<String>,
    /// How the denied item's `run` call was read, which its approved replay's
    /// reply reports ([`crate::authorization::fence::Crossing::with_call_notes`]).
    #[serde(default)]
    call_notes: Vec<String>,
    /// Origin marker for background terminal fence prompts, which should not
    /// resume/re-dispatch an agent turn when answered.
    #[serde(default)]
    origin: Option<String>,
}

/// Parse a stored `tool_input` as a fence crossing. Returns `None` for a legacy
/// tool prompt (whose `tool_input` lacks the verb/descriptor/request shape) and
/// for an authority request (which carries no `descriptor`, by design).
fn parse_crossing_detail(tool_input: &str) -> Option<CrossingDetail> {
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

/// Classifies what an allow would do, not who may answer. Ancestry and the
/// answering run's effective grants are checked separately.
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

/// Agent-facing guidance for a stored, pending request.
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

/// Test-visible probe proving the fence and authority stored shapes stay
/// mutually exclusive.
#[cfg(test)]
pub(crate) fn parses_as_crossing(tool_input: &str) -> Option<String> {
    parse_crossing_detail(tool_input).map(|detail| detail.descriptor)
}

impl CrossingDetail {
    fn is_batch(&self) -> bool {
        self.verb == "run" && !self.is_terminal_origin()
    }

    fn is_terminal_origin(&self) -> bool {
        self.origin.as_deref() == Some("terminal")
    }

    /// Whether this crossing names no path an approval could widen.
    ///
    /// A path-scoped crossing widens one named path and the sandbox is still
    /// constructed around the re-execution. Anything else has no path to widen:
    /// the kernel reported a blocked command without reporting what it touched,
    /// or the row carries a kind this build does not know. The fence no longer
    /// raises such a crossing, so it arrives only as a stored prompt.
    ///
    /// Asked as "is this a known path-scoped kind?" rather than "is this the
    /// command kind?", so an unrecognized tag lands here. See
    /// [`fence::tag_is_path_scoped`] for the two ways an unrecognized tag
    /// arrives.
    fn names_no_path(&self) -> bool {
        !crate::authorization::fence::tag_is_path_scoped(&self.kind)
    }

    /// The key a session grant holds this crossing under. A crossing that names
    /// no path has nothing for a grant to hold: its descriptor is a command, and
    /// a command's text must not reach a policy's list of granted paths.
    fn session_key(&self) -> Option<&str> {
        (!self.names_no_path()).then_some(self.descriptor.as_str())
    }

    /// Whether allowing this crossing would open a path on the sensitive-read
    /// denylist: a read crossing, which only that list refuses, or any crossing
    /// whose path overlaps it, since a writable path is readable too.
    fn opens_sensitive_read(&self, deny_read: &[std::path::PathBuf]) -> bool {
        use crate::authorization::fence::{descriptor_grant, CrossingKind};
        self.kind == CrossingKind::SensitiveHostRead.tag()
            || descriptor_grant(&self.descriptor).is_some_and(|(path, _)| {
                deny_read
                    .iter()
                    .any(|denied| cairn_core_base::services::sandbox::paths_overlap(&path, denied))
            })
    }

    /// The part of Cairn's own state allowing this crossing would reach, whatever
    /// verb raised it. A rerun's grant refuses this outright; the `write` verb
    /// builds no policy, so its crossing arrives here.
    fn cairn_state_reached(&self) -> Option<std::path::PathBuf> {
        crate::authorization::fence::descriptor_grant(&self.descriptor)
            .and_then(|(path, _)| cairn_core_base::services::sandbox::cairn_state_reached_by(&path))
    }
}

/// Live-wait state captured while recording a permission answer. Public for the
/// suspend/resume regression tests, which call [`record_permission_response`]
/// directly to assert the NULL-turn predecessor recovery.
#[derive(Debug)]
pub struct PermissionResponseResume {
    pub run_id: String,
    pub session_id: Option<String>,
    pub issue_id: Option<String>,
    pub predecessor_turn_id: Option<String>,
    /// What the answer did to the run's turn lineage, decided in the same
    /// transaction that recorded it. `None` for a duplicate answer or a request
    /// with no recoverable predecessor turn.
    pub successor: Option<HostWaitSuccessor>,
    pub job_id: Option<String>,
    pub duplicate: bool,
    /// The request had been withdrawn when this answer reached it: what the
    /// answerer is told instead. Read in the same transaction that would have
    /// recorded the answer, so a withdrawal that lands after the resolver's
    /// first look is still caught before any effect.
    pub withdrawn_notice: Option<String>,
}

impl PermissionResponseResume {
    /// The turn the run continues in after this answer, when the answer owns
    /// one: the `permission_response` successor, whether this answer minted it
    /// or a sibling permission of the same predecessor did.
    pub fn successor_turn_id(&self) -> Option<&str> {
        match self.successor.as_ref() {
            Some(HostWaitSuccessor::Successor { turn_id, .. }) => Some(turn_id),
            _ => None,
        }
    }
}

/// Persist an "allow all" decision for the agent that owns a permission request.
///
/// The normal permission response schema only has per-request allow/deny. The
/// desktop's Allow all button additionally flips the requesting agent's worktree
/// fence in the execution snapshot to [`Fence::Allow`] and tells any live process
/// for that agent to switch permission mode. The database is resolved from the
/// request id so team executions update their synced replica rather than the
/// private database.
///
/// # Why this takes an [`OperatorApproval`]
///
/// Turning off an agent's containment fence is a capability expansion, and it is
/// the one that subsumes every other. `Fence::Allow` means
/// [`sandbox_applies`](cairn_core_base::services::sandbox::sandbox_applies) is false, so
/// no sandbox policy is built at all: after this call the same live agent's next
/// shell item runs unconfined, no kernel denial is produced, and every refusal
/// keyed on a denial -- including the one protecting the desktop operator
/// credential -- has nothing to fire on. An agent that could call this without a
/// capability could therefore read the credential that approves authority, which
/// would make the authority boundary a function of a switch the agent controls.
///
/// So the capability is required by the signature rather than checked by a
/// caller: only [`PermissionAnswer::allow_all`] asks for it, and it takes an
/// [`OperatorApproval`]. A surface answering a containment prompt with a plain
/// `allow` is unaffected; only turning the fence off needs an operator.
///
/// It is planned here and written by the record transaction, never on its own:
/// a fence flip committed separately from the answer could land and then lose
/// the answer to a withdrawal, leaving a request nobody answered with the
/// sandbox off.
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
    // "Allow all" is a containment decision, and an authority prompt is not a
    // containment prompt. Flipping the fence here would answer a question the
    // operator was not asked -- they were shown a named capability to approve,
    // not a host path -- and it would leave the agent with an unlogged, blanket
    // escape as a side effect of approving one MCP server. Refuse rather than
    // silently doing the wrong half: the authority answer they want is a
    // lifetime on the prompt itself, which is journaled and revocable.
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

/// Carry an accepted "Allow all" to the live processes it governs. Called only
/// after the record transaction that wrote the snapshot has committed.
async fn apply_allow_all(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    plan: &AllowAllPlan,
    approval: &OperatorApproval,
) {
    // A fence flip is neither journaled nor revocable (which is why an
    // authority prompt refuses it), so the log line is the only record that it
    // happened and who did it. Names the operator and the transport that was
    // actually verified, never anything the payload claimed.
    log::info!(
        "permission {request_id}: operator {} ({}) turned off agent '{}' containment fence for execution {}",
        serde_json::to_string(approval.actor()).unwrap_or_else(|_| "<invalid actor>".to_string()),
        serde_json::to_string(&approval.appearance().evidence().transport)
            .unwrap_or_else(|_| "<invalid transport>".to_string()),
        plan.agent_id,
        plan.execution_id,
    );
    // Process-state propagation is host-local (live processes are keyed by
    // session in memory), but the job-session lookup it drives reads the owning
    // database.
    propagate_fence_allow_to_processes(orch, db, &plan.execution_id, &plan.agent_id).await;
    let change = crate::notify::execution_db_change_for_id(db, &plan.execution_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", change);
}

/// What a withdrawn request tells an answer, including an "Allow all" that
/// therefore changed nothing.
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

/// Write the snapshot only while the request that asked for it has not been
/// withdrawn. `false` means the withdrawal won and nothing was written.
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

/// Resolve a pending permission request: record the answer, record any session
/// grant, broadcast (waking an inline-waiting handler), and — when the run
/// durably suspended past the inline budget — resume it.
///
/// For a worktree-fence crossing, an allow re-executes the originating verb with
/// the grant in place and attaches its real output as the synthetic tool_result;
/// a deny attaches an error result. For a legacy tool prompt, the response JSON
/// itself is the result. Callers map their UI/resource shapes to
/// `(decision, scope)` and call this. Session scope remains internal bookkeeping;
/// prompt response payloads only expose allow/deny behaviors.
pub async fn resolve_permission_request(
    orch: &Orchestrator,
    request_id: &str,
    answer: PermissionAnswer,
) -> Result<ResolveOutcome, String> {
    resolve_permission_request_impl(orch, request_id, answer, true).await
}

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
    // Resolve the owning database ONCE (fail-closed, CAIRN-2227): a team
    // execution's permission_requests/runs/turns/issue rows live WHOLLY in its
    // synced replica, so the response record, the successor turn, and the
    // issue-status recompute must all land there. Reading the private DB instead
    // returns no row — the answer errors `Permission request not found` and
    // returns before the resume, leaving the run parked at the approval gate.
    // The resume mechanics (store_tool_result_event_with_turn / continue_job_impl)
    // already self-route by run/job, so threading this handle covers the rest.
    let owning_db =
        cairn_core_base::routing::owning_db_for_permission_request(&orch.db, request_id)
            .await
            .map_err(|e| format!("Permission request not found: {}", e))?;
    let record = get_permission_request_record(&owning_db, request_id)
        .await
        .map_err(|e| format!("Permission request not found: {}", e))?;

    // Ahead of every claim, grant, and record: a withdrawn request accepts no
    // answer at all. Its turn has already been handed back. This is the fast
    // path; the record transaction below is the authority, for a withdrawal
    // that lands after this read.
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

    // Turning the fence off is the operator capability that subsumes every
    // other, so it is refused here, at the canonical boundary, for any answer
    // that does not carry one -- even though only an operator constructor sets
    // the flag.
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
            // Tool prompts receive the existing journaled effective-grants
            // refusal below. A delegable crossing still needs an effective grant.
            Approval::ToolPrompt | Approval::Delegable(_) => {}
        }
    }

    answer_authorization::authorize(orch, &owning_db, &record, &answer, true).await?;

    let status = match decision {
        PermissionDecision::Allow => "allowed",
        PermissionDecision::Deny => "denied",
    };
    // The winning answer is recovered after an independently leased domain
    // action, including after process loss. Persist session scope in the claim;
    // keeping it only in this invocation would narrow a recovered allow to once.
    let behavior = match (decision, scope) {
        (PermissionDecision::Deny, _) => "deny",
        (PermissionDecision::Allow, PermissionScope::Once) => "allow",
        (PermissionDecision::Allow, PermissionScope::Session) => "allow_session",
    };

    if use_gate {
        let claim = crate::channels::ledger::claim_ask_resolution(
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
            crate::channels::ledger::AskClaim::Won(winner) => (true, winner),
            crate::channels::ledger::AskClaim::Existing(winner) => (false, winner),
        };
        let answered_by_this_caller = won
            || (winner.winner_surface == resolution_surface
                && winner.winner_actor == resolution_actor.as_deref().unwrap_or_default());
        // A later answer from someone else is told what already won. It is not
        // an authority failure: nothing about this caller was refused, there is
        // simply nothing left for it to decide or apply.
        if !answered_by_this_caller && winner_settled_for_a_later_answer(&winner) {
            return Ok(ResolveOutcome {
                duplicate: true,
                issue_id: None,
                withdrawn: None,
                prior: Some(PriorAnswer::from_winner(&winner)),
            });
        }
        // The stored winner is what executes. A retry by the winner itself
        // that asked for something else is told so too.
        let prior = (!answered_by_this_caller || winner.answer != behavior)
            .then(|| PriorAnswer::from_winner(&winner));
        let caller_note = answer.note.clone();
        let (winning_decision, winning_scope) = match winner.answer.as_str() {
            "allow" => (PermissionDecision::Allow, PermissionScope::Once),
            "allow_session" => (PermissionDecision::Allow, PermissionScope::Session),
            "deny" => (PermissionDecision::Deny, PermissionScope::Once),
            value => return Err(format!("invalid stored permission winner answer {value:?}")),
        };
        let mut winning_answer = match recovered_permission_answer(winning_decision, &winner) {
            Ok(answer) => answer.with_containment_scope(winning_scope),
            Err(_error)
                if matches!(
                    resolution_transport,
                    AppearanceTransport::AuthenticatedOperator
                        | AppearanceTransport::AuthenticatedDesktop
                ) && answer.operator_approval().is_some()
                    && winner.winner_surface == resolution_surface
                    && winner.winner_actor == resolution_actor.as_deref().unwrap_or_default() =>
            {
                // A verified caller may carry the unpersistable operator
                // capability across a retry, but only for the exact transport
                // and actor that won durably. Stored labels alone still cannot
                // recreate authority, and the stored answer below remains the
                // decision that executes.
                answer
            }
            Err(error) => return Err(error),
        };
        winning_answer.decision = winning_decision;
        winning_answer.provenance_resolution_id = Some(winner.resolution_id.clone());
        // The note is the caller's own words, so it rides only on the caller's
        // own answer. A winner recovered after its answerer went away (a crash
        // mid-apply) is applied without one: the ledger keeps the decision, not
        // the text.
        winning_answer.note = if answered_by_this_caller {
            caller_note
        } else {
            None
        };
        let now = chrono::Utc::now().timestamp_millis();
        let Some(lease) =
            crate::channels::ledger::try_lease_ask_action(&owning_db, request_id, now, 60_000)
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
                // A withdrawal that won the race is what the receipt says.
                let receipt = outcome
                    .withdrawn
                    .clone()
                    .unwrap_or_else(|| format!("✓ answered: {behavior}"));
                crate::channels::ledger::finalize_ask_resolution(
                    &owning_db,
                    request_id,
                    &receipt,
                    chrono::Utc::now().timestamp_millis(),
                )
                .await?;
                // This call applied someone else's winning answer; its own was
                // not recorded, and the receipt says so.
                let prior = prior.map(|prior| PriorAnswer {
                    applied: true,
                    ..prior
                });
                Ok(ResolveOutcome { prior, ..outcome })
            }
            // The ledger decides whether this is worth attempting again. A
            // recovered winner may be an answer that is not allowed to approve
            // this prompt, and leaving that on the gate is what blocks the
            // operator whose approval it is waiting for; parking withdraws it,
            // so the caller who just hit this refusal can answer it themselves.
            Err(error) => {
                crate::channels::ledger::record_ask_action_failure(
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

    // An authority request answers with the same minimal `{behavior}` shape a
    // fence crossing does: both re-drive the originating verb, so the waiting
    // handler only needs to know allow from deny.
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
        // The accepted answer must always have a deliverable outcome, including
        // a process loss between applying the move and saving its exact result.
        // A retry reports uncertainty rather than repeating an already-applied act.
        let mut response: serde_json::Value =
            serde_json::from_str(&response_json).map_err(|error| error.to_string())?;
        response["queueMoveOutcome"] = format!(
            "The operator answered your queue move request ({behavior}), but its final move outcome could not be confirmed. Read the queue before retrying."
        ).into();
        response_json = response.to_string();
    }

    // "Allow all" is planned before the record and written BY it, so the fence
    // turns off exactly when the answer is accepted and never otherwise.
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

    // Withdrawn between the first read and the record: nothing below may run,
    // not the resolution columns, not a session allowance, not the broadcast,
    // and (written in that same transaction) not an "Allow all".
    if let Some(notice) = resume.withdrawn_notice.take() {
        return Ok(ResolveOutcome {
            duplicate: false,
            issue_id: None,
            withdrawn: Some(with_allow_all_note(notice, answer.allow_all)),
            prior: None,
        });
    }

    // Accepted: the snapshot already says `allow`. Tell the live processes
    // before the broadcast or the resume re-drives anything under them.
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

    // Mint the grant BEFORE any resume: the re-dispatched verb re-runs the same
    // authorization check, so the grant has to already be on disk for it to find
    // one. An approval that was not recorded is not an approval, so a minting
    // failure turns the allow into a refusal the agent actually sees, rather
    // than a silent re-prompt whose cause is only in the logs.
    //
    // Guarded on `duplicate` for the same reason the broadcast and the resume
    // below are: a request that was already answered has already had its
    // consequences. Without this, re-answering a completed authority prompt
    // mints another grant every time — and for a standing lifetime each one is
    // separately revocable, so revoking the grant an operator can see would
    // leave its twins live. `record_permission_response` reports the duplicate
    // rather than refusing, because a duplicate answer is an ordinary race (two
    // windows, an inline waiter and a slow-path answer), so the caller is the
    // one that has to know which effects are once-only.
    let mut mint_failure: Option<String> = None;
    // An allow whose asker's holder drifted mints nothing and is not a
    // failure: the waiter, or the re-dispatched verb on a durable resume,
    // reaches the gate again with fresh facts and a new card is raised.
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
            // Save the result before delivering it, so a failed notification can
            // be retried without performing the move again. The message itself
            // is idempotently keyed by this permission request's id.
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
    // The decision as it finally stands, not the row's provisional allow: a
    // grant that could not be minted, or a holder that drifted, travels with it.
    let finalized_json = match (mint_failure.as_deref(), holder_drift.as_deref()) {
        (Some(error), _) => with_grant_error(&response_json, error),
        (None, Some(note)) => with_holder_drift(&response_json, note),
        (None, None) => response_json.clone(),
    };
    // An authority card's live waiter registered under its tool call, which a
    // superseding card keeps, so this answer reaches it whichever card in the
    // chain it last heard of.
    let call_key = (authority.is_some() && !batch_crossing)
        .then(|| call_waiter_key(&record.run_id, &record.tool_use_id))
        .flatten();
    // Snapshot the live-wait state before broadcasting. The broadcast can wake
    // an inline waiter immediately; that waiter then transitions the process out
    // of `AwaitingHost` while this resolver is still running. If we checked after
    // the send, the slow-path guard could misread the inline wakeup as a durable
    // suspend and try to resume the same permission a second time.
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
        // A failed delivery means the waiter relinquished: it is parking or
        // parked, and this answer's resume is this resolver's to drive.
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
    // A batch crossing hands its grant and reply to an explicit owner: the
    // registered inline waiter, or the durable driver that resumes the job.
    // Without either, the answer takes the ordinary path below.
    let batch_owned = batch_crossing && (inline_waiter_was_present || should_resume);

    // Containment session bookkeeping (only on allow + session). Authority
    // requests are excluded on purpose: their reuse is the journaled grant, not
    // a containment grant. The grant is held for the requesting run's session
    // and answers no other.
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

    // The record recomputed the issue's and thread's attention in its own
    // transaction. Attention bookkeeping is host-local (CAIRN-2186), so the
    // wake stays on orch.
    if let Some(issue_id) = resume.issue_id.as_deref() {
        orch.wake_for_issue(issue_id).await;
    }

    // Provider prompts, non-batch crossings and unowned batch answers use the
    // native broadcast.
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
        // A waiter that relinquished may still be handing its turn to the
        // park; resume only once that park has landed.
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
        // Park-forever signature (CAIRN-2123): the run durably suspended (no
        // inline waiter), this is the first answer (not a duplicate), and yet
        // the answer has no turn to continue in -- the predecessor is missing
        // or the run has no job/session. The resume-time predecessor fallback
        // should have recovered one; if this fires, a permission was answered
        // but its run stays parked. Logged at warn so a recurrence is
        // diagnosable from logs, not just a live DB peek. An open provider turn
        // is not this: its live poll receives the broadcast.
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

/// Resolve a permission request addressed by its node URI segment (the
/// `permissions/{segment}` resource patch path). Looks the request id up from
/// the node coordinates + segment, then delegates to
/// [`resolve_permission_request`].
///
/// `task_name: None` addresses a permission on the node itself; `Some` addresses
/// one raised by a sub-agent task beneath that node. A task's job has a parent,
/// so it is only reachable through its parent node's coordinate, never as a
/// node in its own right.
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

/// Re-read the pending card at delivery so old pushes do not advertise actions
/// on a request that has since been answered or withdrawn.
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

/// Build the response JSON for a resolved request. A fence crossing or
/// authority request gets a minimal `{behavior}` the waiting verb handler
/// parses, and a deny also names its denier and carries the denier's note, which
/// [`denial_text`] renders for the agent. A legacy prompt gets the exact
/// Claude/Codex permission schema.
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

/// Attach a grant-minting failure to a response the inline waiter will read.
/// Falls back to a minimal object if the response is not JSON, so the waiter
/// still learns the approval did not take effect.
fn with_grant_error(response_json: &str, error: &str) -> String {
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

/// Key carrying a grant-minting failure on an otherwise-allowing response.
pub(crate) const GRANT_ERROR_KEY: &str = "grantError";

/// Key marking an allow that minted nothing because the asker's holder
/// changed since its card was raised. The waiter asks again rather than
/// treating it as a refusal or an approval.
pub(crate) const HOLDER_DRIFT_KEY: &str = "holderDrift";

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

/// Key marking a broadcast answer whose resolver resumes the run itself.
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

fn should_resume_permission_response(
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

/// Continue a batch crossing withdrawn after its provider turn ended through
/// the call's own result, as its durable driver would have. Answers whether
/// it took the continuation; any other withdrawal is handed back as before.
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

/// Resume a run that durably suspended on a permission request.
///
/// Stores a synthetic tool_result for the originating call's `tool_use_id` and
/// resumes the job. For a fence allow the result is the re-executed verb's real
/// output; for a fence deny it is an error; for a legacy prompt it is the
/// decision JSON (the prompt's own result; the backend re-runs the gated tool).
#[allow(clippy::too_many_arguments)]
async fn resume_suspended_permission(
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

    // An authority allow re-drives the verb with the minted grant already on
    // disk, so the re-check finds it. Unlike a fence allow there is nothing
    // transient to insert: the grant IS the durable record, which is exactly
    // what makes it listable and revocable.
    if let Some(detail) = authority {
        // The operator allowed it but the grant did not persist, so there is no
        // authority to re-dispatch under. Say that plainly instead of letting
        // the re-check quietly re-prompt for the same thing.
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
                // Another ungranted boundary in the same batch re-suspended the
                // run on a fresh request; that request's answer drives the next
                // resume.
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
        // Every answer to a `run` crossing ends its call, whose own answer was
        // only the suspension marker, so each carries how the call was read.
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
                    // A `once` grant answers the stored call alone, and only while
                    // it is re-dispatched. A `session` grant was already recorded
                    // for this run's session by the caller, except for batch
                    // crossings, which install it only once the driver is eligible.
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
                        let reply = re_dispatch_verb(orch, detail).await;
                        drop(approved_call);
                        // If the re-dispatched verb tripped ANOTHER ungranted crossing
                        // it durably re-suspended the run on a fresh pending request.
                        // That request's own answer drives the next resume — do not
                        // attach the (suspend-marker) result or continue the run here,
                        // which would hand the agent a misleading result and race the
                        // new request's resume.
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
        // Legacy/Codex prompt: the decision JSON is the prompt call's result.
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

/// Continue a permission the previous host answered but did not get as far
/// as starting: a fenced batch or an authority card. The transcript is the
/// result ledger. Once an approval is recorded, absence of a result does not
/// prove the act never ran, so an approval is reported with its outcome
/// unknown and never replayed; a retry passes the gate again, which acts only
/// on a grant the approval actually recorded.
///
/// Several parked calls of one turn can share a successor. Every one of their
/// results is stored, in the order the turn issued the calls, before that
/// successor starts once: a successor started on the first answer would leave
/// the rest to a later boundary, and a host lost after that start would
/// strand them outside the next boot's unstarted-successor query. A write that
/// still fails after a few attempts settles the group as failed, recording the
/// reason on every answer in it, so the outcome is visible rather than a
/// successor left pending until some later boot.
pub(crate) async fn recover_permission_answers(orch: &Orchestrator, boot_at: i64) -> DbResult<()> {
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

/// Writes a recovered result is given before its group is settled as failed.
const RECOVERED_RESULT_WRITE_ATTEMPTS: u64 = 3;

/// One recovered answer: its request, run, predecessor turn, session, job,
/// successor turn, resolution receipt and tool call.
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

/// Store every answer's result for the calls sharing `turn_id`, in call order,
/// then start that successor once with all of them.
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
        // What the call was asked about, as its denial names it.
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
        // Whether the call has a result and whether that result's text is
        // still inline are separate questions: archival keeps a `tool_result`
        // row's `toolUseId` but moves `toolResult` out of `data`. A row
        // whose text is gone still answers the call, so it must never be
        // answered again.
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
            // A result that cannot be written fails the whole group, never
            // this answer alone: its siblings share the successor, so it is
            // settled once and every answer in the group records why, in one
            // transaction. If that cannot commit, nothing changes and the next
            // boot selects the group again. Nothing is rerun, and the stored
            // approval grants nothing.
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

/// Attach the synthetic tool result to the call the agent is waiting on and
/// continue the job. Shared by the fence, authority, and legacy-prompt resume
/// paths so all three land the result identically.
///
/// The job continues INTO the successor the answer minted, by explicit id; it
/// never allocates a turn of its own. When the job is busy with something else
/// the result goes through its queue instead, where nothing is minted and so
/// nothing can strand.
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
            // The driver settles and records its own refusal; nothing further
            // for the caller to report.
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

/// Journal an operator's refusal of an authority request.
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
    // Another thread's entry moves as that thread's slice, so the protection
    // check confirms under the queue lock that it is still the owner's; the
    // provenance stays the asking run.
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

/// Mint the grant an allowed authority request earns.
///
/// The anchors come from the request row and the resume state, never from the
/// answering surface: a `turn` grant anchors to the turn the run will CONTINUE
/// in (an approval that expired the instant the agent resumed would authorize
/// nothing), and a `session` grant anchors to the run's durable session so it
/// survives a runner restart.
async fn mint_authority_grant(
    orch: &Orchestrator,
    record: &PermissionRequestRecord,
    detail: &super::authority_prompt::AuthorityPromptDetail,
    answer: &PermissionAnswer,
    resume: &PermissionResponseResume,
) -> Result<(), String> {
    // The operator approved exactly what the card showed: the mutation mode,
    // the MCP configuration for an MCP write, and, for Once, the act itself. A
    // prompt that reached the operator without a fact its approval must bind
    // cannot be turned into a grant at all.
    // Queue-move cards approve one act, regardless of the answering surface.
    let lifetime = if detail.queue_move_ask || detail.authority.is_queue_move() {
        AuthorityLifetimeKind::Once
    } else {
        answer.grant_lifetime()
    };
    // A bucket card froze what each lifetime mints; the answer mints exactly
    // that, once the asker's holder, read now, still derives it.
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
        // Both the issuer and the approver come from the capability the
        // answerer actually held, not from anything it claimed. Only an
        // authenticated operator reaches a mint at all (see the resolver's
        // authority check), so the approver here is always a real, trusted
        // identity rather than a name someone typed.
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

/// Persist an issued grant (the tail of [`mint_authority_grant`]).
async fn mint_issued_grant(
    orch: &Orchestrator,
    issue: crate::authorization::GrantIssue,
) -> Result<(), String> {
    // Grants live in the private database on every path, so what enforcement
    // reads is what the grant list shows and what revocation reaches.
    //
    // For a team run this is correct because an answer is only ever executed by
    // the runner that OWNS the execution. A teammate's answer arrives as a
    // remote intent, and `team_remote_intents` gates on
    // `executions.runner_device_id` at three layers: the candidate scan joins on
    // it, the claim UPDATE carries an EXISTS on it, and `verify_owner` re-checks
    // after the claim to catch a reassignment landing in between. So the mint
    // always happens on the runner that will re-dispatch the write, which is the
    // one whose private database the re-check reads.
    //
    // Ownership CHANGING is not the hazard — it is a supported flow, and its
    // outcome is the conservative one: the old owner's grant stays on the old
    // machine and the run re-prompts on the new owner's, which is exactly right
    // for a per-install grant, since the operator who now owns the execution is
    // the one who should be asked. The hazard is an answer being executed
    // anywhere OTHER than the owning runner, which is what those three layers
    // prevent; defeating them would mint a grant on one machine while the run
    // re-prompts forever on another.
    crate::authorization::issue_grant(&orch.db.local, issue)
        .await
        .map(|_| ())
}

/// True if the run has a still-pending permission request — used to detect that
/// a slow-path re-dispatch tripped another crossing and re-suspended the run.
async fn has_pending_permission_request(db: &LocalDb, run_id: &str) -> DbResult<bool> {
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

/// Re-execute a fenced verb with the grant already in place. The verb's reply
/// becomes the synthetic tool_result the resumed agent sees.
///
/// The futures are boxed: a `write` that answers a `permissions` patch can
/// resolve a fenced `write` crossing, which re-enters `handle_write` here — an
/// indirectly recursive async fn that must be heap-allocated.
async fn re_dispatch_verb(orch: &Orchestrator, detail: &CrossingDetail) -> (String, bool) {
    re_dispatch_request(orch, &detail.verb, &detail.request).await
}

/// Re-execute a verb from its stored request. Shared by the fence and authority
/// resume paths: once the grant (of either kind) is in place, both simply
/// re-drive the exact call the agent made. Answers the reply's text and whether
/// it is an error, as [`re_dispatched_reply`] renders them.
async fn re_dispatch_request(
    orch: &Orchestrator,
    verb: &str,
    request: &McpCallbackRequest,
) -> (String, bool) {
    let output = re_dispatch_output(orch, verb, request).await;
    re_dispatched_reply(verb, output)
}

/// The stored call re-driven through the verb host that owns it.
async fn re_dispatch_output(
    orch: &Orchestrator,
    verb: &str,
    request: &McpCallbackRequest,
) -> String {
    orch.callbacks()
        .replay_approved_callback(orch, verb, request)
        .await
}

/// A re-dispatched verb's output as the agent is handed it: what its client
/// renders for the same call answered inline. A write's report is led by its
/// failure line and is an error whenever an item or its commit failed.
fn re_dispatched_reply(verb: &str, output: String) -> (String, bool) {
    if crate::callback::types::is_change_tool_name(verb) {
        let shown = cairn_common::delivery::change_result_text(&output);
        return (shown.text, shown.is_error);
    }
    (output, false)
}

/// Facts shown by a native ceremony for a durable permission answer.
pub enum PermissionVerificationFacts {
    Lifetime {
        /// The scope as the summary shows it; `None` for a place whose scope
        /// is an internal key (a bucket), which the binding names instead.
        place: Option<String>,
        /// The canonical scope the signed act binds.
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
    // What the operator signs is rendered from the set the answer mints.
    let minted = if detail.minted.is_empty() {
        None
    } else {
        let fresh =
            crate::authorization::holder::holder_facts_for_run(orch, &record.run_id).await?;
        match detail.minted_for_answer(Some(fresh), lifetime) {
            Ok(set) => set,
            // The card no longer says what an answer would mint. Nothing is
            // approved; the card is withdrawn and its asker asks again.
            Err(error) if error == super::authority_prompt::HOLDER_DRIFT_REFUSAL => {
                return Err(retire_drifted_card(orch, &db, &record).await);
            }
            Err(error) => return Err(error),
        }
    };
    let labels = binding_labels(&db, minted.as_ref(), &detail.authority.scope).await;
    Ok(PermissionVerificationFacts::Lifetime {
        // A bucket place's scope is an id-keyed authority key, never shown;
        // its binding names the bucket instead.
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

/// Replace a card whose asker's holder changed before the operator verified
/// an answer to it. No answer is recorded, so nothing unverified is approved.
/// Returns what the operator is told.
///
/// The replacement never depends on who still waits. The stale row is
/// withdrawn and a fresh pending card for the same tool call is filed from the
/// run's current facts, in one transaction, and the turn is left as the wait
/// left it. Then the old card's id is sent the replacement's id
/// ([`REPLACED_BY_KEY`]): an inline waiter still holding it follows to the
/// replacement and keeps waiting (taking its recorded answer if one already
/// landed), and a run that already parked is waiting on the same tool call the
/// replacement answers. Whichever order the notice, the budget and an answer
/// arrive in, the call has exactly one consumer of the replacement's answer.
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

/// Key naming the request that superseded a drifted card for the same call.
pub(crate) const REPLACED_BY_KEY: &str = "replacedBy";

/// The card that owns a parking wait's call: follow the supersessions its
/// request's row records. Only the park's name for the wait depends on it;
/// an answer to any card in the chain reaches the call through its
/// registration or, once the wait relinquished, through the durable resume.
async fn card_owning_call(db: &LocalDb, mut request_id: String) -> String {
    // A chain longer than this would need a drift per hop while one call
    // waits; stop rather than walk an unbounded chain.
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

/// The request a broadcast says superseded the one being waited on.
fn replaced_by(response_json: &str) -> Option<String> {
    serde_json::from_str::<serde_json::Value>(response_json)
        .ok()?
        .get(REPLACED_BY_KEY)?
        .as_str()
        .map(str::to_string)
}

/// Supersede a drifted card: withdraw it and file the same tool call's card
/// again from the run's current holder facts, in one transaction. Returns the
/// new request's id, or `None` when the old one was no longer pending.
async fn supersede_drifted_card(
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
    // The superseded row names its replacement, so a wait that parks before
    // the broadcast notice reaches it still finds the card that owns its call.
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

/// The names a signed summary shows for the ids a grant binds: the holder's
/// issue, thread or project address, and a bucket place's owning thread.
/// Resolved when the summary is rendered; an id stands in only when its
/// address cannot be read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BindingLabels {
    pub holder: Option<String>,
    pub bucket_thread: Option<String>,
    /// The bucket's name, read from the bucket index by the place's bucket id.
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

/// The signed summary of who a grant binds and, at a bucket place, what it
/// opens there. A bound holder is named first; "any caller" is said only of
/// a standing grant that truly binds no one.
fn grant_verification_binding(
    principal: &cairn_common::authorization::AuthorityPrincipal,
    audience: &cairn_common::authorization::AuthorityAudience,
    constraints: Option<&cairn_common::authorization::AuthorityConstraintSet>,
    scope: &cairn_common::authorization::AuthorityScope,
    lifetime: AuthorityLifetimeKind,
    labels: &BindingLabels,
) -> Result<String, String> {
    if let Some(place) = scope.bucket_place() {
        // What the operator signs must say which bucket opens, by name, and
        // whose runs hold it, by address; an id is not something a person
        // can check.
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
    // Standing ignores the original run, but still checks the exact audience
    // and, when one was recorded, the actor.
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

    // A holder-bound standing grant names its holder, never "any caller".
    use cairn_common::authorization::{AuthorityConstraint, AuthorityConstraintSet};
    use cairn_common::standing_grant::GrantHolder;
    let held = |holder| AuthorityConstraintSet::new(vec![AuthorityConstraint::Holder { holder }]);
    let unbound = AuthorityPrincipal::default();
    let lease = held(GrantHolder::Thread {
        project_id: "demo".into(),
        thread_id: "t-1".into(),
    });
    let thread_label = BindingLabels {
        holder: Some("cairn://p/demo/storage".into()),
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
        "runs acting for thread cairn://p/demo/storage",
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
        bucket_thread: Some("cairn://p/demo/storage".into()),
        bucket_name: Some("runs".into()),
    };
    // A bucket that cannot be named is not offered for a lasting approval.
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
        "runs of issue cairn://p/demo/9612 until it resolves; read in bucket runs of cairn://p/demo/storage at runs"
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
        append.ends_with("append (create only) in bucket runs of cairn://p/demo/storage at runs")
    );
    for summary in [read, append] {
        assert!(!summary.contains("any caller"), "{summary}");
    }
}

async fn get_permission_request_record(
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

/// [`record_permission_response`], also writing an execution snapshot
/// (`(execution_id, snapshot_json)`) in the same transaction if and only if
/// this answer is the one recorded.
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
                // CAIRN-2123: a fence crossing raised during the warm-reuse
                // `Busy`-without-turn window stored `turn_id = NULL`. By the time
                // the answer arrives (past the inline budget) the job's turn is
                // long since persisted in `jobs.current_turn_id` and interrupted
                // to a terminal state by the durable suspend, so recover it as
                // the predecessor. Without this the successor turn is never
                // created, `should_resume_permission_response` stays false, and
                // the run parks forever (allow and deny both no-ops). A request
                // with no owning job legitimately has no turn and
                // must NOT be force-resumed, so the fallback is gated on job
                // ownership.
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

                // The answer and its successor commit together: a reader never
                // sees an answered request whose continuation is undecided.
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

fn build_codex_permission_response(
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

fn build_codex_mcp_elicitation_response(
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

/// Fixtures this module's tests share with other modules' and crates' tests.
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

    /// The issue, execution, parent and child jobs and runs that
    /// [`seed_allow_all_permission`] files its prompt under, with no prompt filed.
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

    /// The property, asserted from the agent's side rather than at a boundary.
    ///
    /// An authenticated ancestor answers through a `permissions` resource, an
    /// [`AnswerSurface::ResourcePatch`]. It may delegate a path-scoped crossing --
    /// that widens one named path with the sandbox still built around the
    /// re-execution. It may not allow a stored command-scoped one, which names
    /// no path to widen.
    ///
    /// This is deliberately not a test about the invoke boundary. Closing one
    /// switch there left two others open, because the boundary tests pinned the
    /// gate rather than the property.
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

    /// Put the fixture's requesting run in a session of its own (`session-a`),
    /// beside the parent's run in `session-parent`, so two agents' sessions
    /// share one orchestrator.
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

#[cfg(test)]
pub(crate) mod tests {
    pub use super::testing::*;
    use super::*;

    #[test]
    fn operator_approval_rejects_actor_snapshot_mismatch() {
        let approval = desktop_approval();
        let other = PrincipalRef::Machine {
            device_id: "other-device".to_string(),
        };
        assert!(OperatorApproval::authenticated(other, approval.appearance().clone()).is_err());
    }
    /// Overwrite the seeded prompt with a real crossing `tool_input`, exactly as
    /// `raise_fence` stores one.
    async fn store_crossing(orch: &Orchestrator, crossing: crate::authorization::fence::Crossing) {
        let tool_input = crossing.stored_tool_input_for_test().replace('\'', "''");
        orch.db
            .local
            .execute_script(format!(
                "UPDATE permission_requests SET tool_input = '{tool_input}' \
                 WHERE id = 'perm-request-1'"
            ))
            .await
            .unwrap();
    }
    async fn perm_status(orch: &Orchestrator) -> Option<String> {
        orch.db
            .local
            .query_opt_text(
                "SELECT status FROM permission_requests WHERE id = 'perm-request-1'",
                (),
            )
            .await
            .unwrap()
    }
    /// An operator allows a standing bucket grant after the asker's issue
    /// resolved: nothing is minted, the answer is not a failure, and the
    /// waiter is told to ask again rather than to proceed or refuse.
    #[tokio::test]
    async fn an_allow_whose_holder_drifted_mints_nothing_and_asks_again() {
        use cairn_common::authorization::{
            AuthorityAudience, AuthorityPrincipal, AuthorityRequest,
        };
        use cairn_common::bucket_place::{BucketAct, BucketPlace};
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        let facts = orch
            .db
            .local
            .read(|conn| {
                Box::pin(async move {
                    crate::authorization::holder::holder_facts_conn(conn, "run-1").await
                })
            })
            .await
            .unwrap()
            .unwrap();
        assert!(facts.issue.as_ref().is_some_and(|issue| !issue.resolved));
        let place = BucketPlace::new("project-1", "t-owner", "b", vec!["runs".into()]).unwrap();
        let request =
            AuthorityRequest::bucket(&place, BucketAct::Read, facts, "read runs".into()).unwrap();
        let detail = crate::authorization::authority_prompt::AuthorityPromptDetail::new(
            "read",
            &request,
            cairn_common::authorization::AuthorityReason::BucketAccess,
            AuthorityPrincipal {
                run_id: Some("run-1".into()),
                ..Default::default()
            },
            AuthorityAudience::workspace(crate::authorization::WORKSPACE_ID),
            McpCallbackRequest::default(),
        );
        assert!(detail.minted.contains_key(&AuthorityLifetimeKind::Standing));
        orch.db
            .local
            .execute(
                "UPDATE permission_requests SET tool_input = ?1 WHERE id = 'perm-request-1'",
                [serde_json::to_string(&detail).unwrap()],
            )
            .await
            .unwrap();
        // The issue resolves between the card and the answer.
        orch.db
            .local
            .execute(
                "UPDATE issues SET status = 'closed', progress = 'closed', closed_at = 2, \
                 completed_at = 2 WHERE id = 'issue-1'",
                (),
            )
            .await
            .unwrap();
        let mut responses = orch.permission_responses.subscribe();
        resolve_permission_request(
            &orch,
            "perm-request-1",
            PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval())
                .with_lifetime(Some(AuthorityLifetimeKind::Standing)),
        )
        .await
        .unwrap();
        let minted = orch
            .db
            .local
            .query_one(
                "SELECT COUNT(*) FROM authority_grants".to_string(),
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        let fresh = crate::authorization::holder::holder_facts_for_run(&orch, "run-1")
            .await
            .unwrap();
        assert!(
            fresh.issue.as_ref().is_some_and(|issue| issue.resolved),
            "the fixture must leave the issue resolved through the answer: {fresh:?}"
        );
        assert_eq!(minted, 0, "a drifted answer mints nothing");
        let (id, response) = responses.try_recv().expect("the answer is broadcast");
        assert_eq!(id, "perm-request-1");
        let response: serde_json::Value = serde_json::from_str(&response).unwrap();
        assert_eq!(
            response[HOLDER_DRIFT_KEY],
            crate::authorization::authority_prompt::HOLDER_DRIFT_REFUSAL
        );
        assert!(
            response.get(GRANT_ERROR_KEY).is_none(),
            "drift is a re-ask, not a failed approval"
        );
    }

    /// A pending bucket card for run-1 whose standing answer would bind its
    /// open issue, with that issue then closed before any answer.
    async fn seed_drifted_bucket_card(orch: &Orchestrator) {
        use cairn_common::authorization::{
            AuthorityAudience, AuthorityPrincipal, AuthorityRequest,
        };
        use cairn_common::bucket_place::{BucketAct, BucketPlace};
        seed_allow_all_permission(orch).await;
        let facts = crate::authorization::holder::holder_facts_for_run(orch, "run-1")
            .await
            .unwrap();
        let place = BucketPlace::new("project-1", "t-owner", "b", vec!["runs".into()]).unwrap();
        let request =
            AuthorityRequest::bucket(&place, BucketAct::Read, facts, "read runs".into()).unwrap();
        let detail = crate::authorization::authority_prompt::AuthorityPromptDetail::new(
            "read",
            &request,
            cairn_common::authorization::AuthorityReason::BucketAccess,
            AuthorityPrincipal::default(),
            AuthorityAudience::workspace(crate::authorization::WORKSPACE_ID),
            McpCallbackRequest::default(),
        );
        assert!(detail.minted.contains_key(&AuthorityLifetimeKind::Standing));
        orch.db
            .local
            .execute(
                "UPDATE permission_requests SET tool_input = ?1 WHERE id = 'perm-request-1'",
                [serde_json::to_string(&detail).unwrap()],
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE issues SET status = 'closed', progress = 'closed', closed_at = 2, \
                 completed_at = 2 WHERE id = 'issue-1'",
                (),
            )
            .await
            .unwrap();
    }

    async fn minted_grants(orch: &Orchestrator) -> i64 {
        orch.db
            .local
            .query_one(
                "SELECT COUNT(*) FROM authority_grants".to_string(),
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap()
    }

    /// The run is durably suspended on a card whose holder drifted before the
    /// operator verified: nothing is approved, and a fresh pending card for
    /// the same tool call replaces it, frozen from the run's current facts.
    #[tokio::test]
    async fn a_suspended_card_whose_holder_drifted_is_replaced_by_a_fresh_card() {
        let orch = test_orchestrator().await;
        seed_drifted_bucket_card(&orch).await;
        let refused = match permission_verification_facts(
            &orch,
            "perm-request-1",
            false,
            AuthorityLifetimeKind::Standing,
        )
        .await
        {
            Ok(_) => panic!("a drifted card must not be verified"),
            Err(refused) => refused,
        };
        assert!(refused.contains("replaced by request"), "{refused}");
        assert_eq!(perm_status(&orch).await.as_deref(), Some("withdrawn"));
        assert_eq!(minted_grants(&orch).await, 0);
        let (id, tool_use_id, tool_input) = orch
            .db
            .local
            .query_one(
                "SELECT id, tool_use_id, tool_input FROM permission_requests \
                 WHERE run_id = 'run-1' AND status = 'pending'"
                    .to_string(),
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .expect("a fresh pending card");
        assert_ne!(id, "perm-request-1");
        assert_eq!(tool_use_id, "tool-1", "it answers the same suspended call");
        assert!(refused.contains(&id), "{refused}");
        let card =
            crate::authorization::authority_prompt::parse_authority_detail(&tool_input).unwrap();
        // The issue resolved and the run acts for no thread, so a standing
        // approval has no holder left to bind; a run-bound one does.
        assert!(!card.minted.contains_key(&AuthorityLifetimeKind::Standing));
        assert!(card.minted.contains_key(&AuthorityLifetimeKind::Turn));
        assert!(has_pending_permission_request(&orch.db.local, "run-1")
            .await
            .unwrap());
    }

    /// Start a live inline wait on run-1's drifted bucket card, the way
    /// raise_authority raises one, and return its handle and request id.
    async fn live_wait_on_drifted_card(
        orch: &Orchestrator,
    ) -> (tokio::task::JoinHandle<&'static str>, String) {
        seed_drifted_bucket_card(orch).await;
        // A live inline wait on the same card, raised the way raise_authority
        // raises one.
        let card: serde_json::Value = serde_json::from_str(
            &get_permission_request_record(&orch.db.local, "perm-request-1")
                .await
                .unwrap()
                .tool_input,
        )
        .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE permission_requests SET status = 'denied' WHERE id = 'perm-request-1'",
                (),
            )
            .await
            .unwrap();
        let waiter = {
            let orch = orch.clone();
            cairn_common::task::spawn(async move {
                await_permission_for_test(&orch, "run-1", "tool-live", "read", &card).await
            })
        };
        let live = loop {
            let pending = orch
                .db
                .local
                .query_opt_text(
                    "SELECT id FROM permission_requests WHERE tool_use_id = 'tool-live' \
                     AND status = 'pending'",
                    (),
                )
                .await
                .unwrap();
            if let Some(id) = pending {
                break id;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        };
        (waiter, live)
    }

    async fn pending_for_live_call(orch: &Orchestrator) -> Vec<String> {
        orch.db
            .local
            .query_all(
                "SELECT id FROM permission_requests WHERE tool_use_id = 'tool-live' \
                 AND status = 'pending'"
                    .to_string(),
                (),
                |row| row.text(0),
            )
            .await
            .unwrap()
    }

    fn deny() -> PermissionAnswer {
        PermissionAnswer::from_operator(PermissionDecision::Deny, desktop_approval())
    }

    /// An inline waiter is still holding the card when its holder drifts at
    /// verification: the replacement is filed whoever waits, the waiter
    /// follows to it and keeps waiting, and the replacement's answer reaches
    /// it. (A waiter whose budget expired first is the suspended case above:
    /// the same replacement, answered through the durable resume.)
    #[tokio::test]
    async fn an_inline_waiter_follows_a_drifted_card_to_its_replacement() {
        let orch = test_orchestrator().await;
        let (waiter, live) = live_wait_on_drifted_card(&orch).await;
        let refused = match permission_verification_facts(
            &orch,
            &live,
            false,
            AuthorityLifetimeKind::Standing,
        )
        .await
        {
            Ok(_) => panic!("a drifted card must not be verified"),
            Err(refused) => refused,
        };
        assert!(refused.contains("replaced by request"), "{refused}");
        let pending = pending_for_live_call(&orch).await;
        assert_eq!(pending.len(), 1, "one card owns the call: {pending:?}");
        assert_ne!(pending[0], live);
        assert!(refused.contains(&pending[0]), "{refused}");
        // The waiter followed the notice and is still waiting.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            !waiter.is_finished(),
            "the waiter keeps waiting on the replacement"
        );
        resolve_permission_request(&orch, &pending[0], deny())
            .await
            .unwrap();
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), waiter)
            .await
            .expect("the replacement's answer reaches the waiter")
            .unwrap();
        assert_eq!(outcome, "decided");
        assert_eq!(minted_grants(&orch).await, 0);
    }

    /// The replacement is answered while the waiter still listens for the
    /// superseded id and no notice ever reaches it: the answer is handed to
    /// the waiter through its call's registration, exactly as the resolver
    /// finalized it.
    #[tokio::test]
    async fn an_answer_to_the_replacement_reaches_the_waiter_without_any_notice() {
        let orch = test_orchestrator().await;
        seed_drifted_bucket_card(&orch).await;
        let card: serde_json::Value = serde_json::from_str(
            &get_permission_request_record(&orch.db.local, "perm-request-1")
                .await
                .unwrap()
                .tool_input,
        )
        .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE permission_requests SET status = 'denied' WHERE id = 'perm-request-1'",
                (),
            )
            .await
            .unwrap();
        let waiter = {
            let orch = orch.clone();
            cairn_common::task::spawn(async move {
                match await_permission_decision(
                    &orch,
                    "run-1",
                    "tool-live",
                    "read",
                    &card,
                    Handoff::Unwatched,
                )
                .await
                {
                    PermissionWait::Decided(response) => Some(response),
                    _ => None,
                }
            })
        };
        let live = loop {
            if let Some(id) = pending_for_live_call(&orch).await.into_iter().next() {
                break id;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        };
        let record = get_permission_request_record(&orch.db.local, &live)
            .await
            .unwrap();
        let replacement = supersede_drifted_card(&orch, &orch.db.local, &record)
            .await
            .unwrap()
            .expect("the card was pending");
        resolve_permission_request(&orch, &replacement, deny())
            .await
            .unwrap();
        let response = tokio::time::timeout(std::time::Duration::from_secs(10), waiter)
            .await
            .expect("the answer reaches the waiter without a notice")
            .unwrap()
            .expect("the waiter is decided");
        let stored = get_permission_request_record(&orch.db.local, &replacement)
            .await
            .unwrap();
        assert_eq!(stored.status, "denied");
        assert_eq!(Some(response), stored.response, "the denial as recorded");
        assert!(orch.permission_waiters.is_empty());
    }

    /// Delivery and the waiter's departure are one handoff: whichever wins,
    /// the answer has exactly one owner. A delivery that succeeds is in the
    /// waiter's hands when it relinquishes; one that fails tells the resolver
    /// to resume the run itself.
    #[test]
    fn delivery_and_relinquishing_hand_the_answer_to_exactly_one_owner() {
        let waiters = std::sync::Arc::new(PermissionWaiters::default());
        for _ in 0..500 {
            let key = call_waiter_key("run-1", "tool-1").unwrap();
            let mut wait = waiters.register(key.clone());
            let resolver = {
                let waiters = waiters.clone();
                std::thread::spawn(move || waiters.deliver(&key, String::from("answer").into()))
            };
            let taken = wait.relinquish().is_some();
            let delivered = resolver.join().unwrap();
            assert_eq!(delivered, taken, "delivered: {delivered}, taken: {taken}");
            drop(wait);
            assert!(waiters.is_empty());
        }
        assert_eq!(call_waiter_key("run-1", ""), None);
    }

    #[tokio::test]
    async fn unknown_stored_channel_winner_fails_closed() {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        crate::channels::ledger::claim_ask_resolution(
            &orch.db.local,
            "perm-request-1",
            "unknown",
            AppearanceTransport::ChannelReply,
            Some("telegram"),
            Some("telegram:1"),
            Some("1"),
            "permission",
            "perm-request-1",
            10,
        )
        .await
        .unwrap();

        resolve_permission_request(
            &orch,
            "perm-request-1",
            PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval()),
        )
        .await
        .expect_err("unknown historical answers must remain invalid");
        assert_eq!(perm_status(&orch).await.as_deref(), Some("pending"));
    }
    #[tokio::test]
    async fn persisted_resource_permission_claim_is_executed_once_by_direct_retry() {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        seed_two_sessions(&orch).await;
        let crossing = || {
            crate::authorization::fence::Crossing::shell_path(
                std::path::Path::new("/tmp/outside.txt"),
                "touch /tmp/outside.txt",
            )
        };
        let session_key = parse_crossing_detail(&crossing().stored_tool_input_for_test())
            .unwrap()
            .session_key()
            .unwrap()
            .to_string();
        store_crossing(&orch, crossing()).await;
        let winner_actor = serde_json::to_string(
            agent_resource_answer(PermissionDecision::Allow)
                .decision_attribution()
                .unwrap()
                .0,
        )
        .unwrap();
        crate::channels::ledger::claim_ask_resolution(
            &orch.db.local,
            "perm-request-1",
            "allow_session",
            AppearanceTransport::ResourcePatch,
            None,
            None,
            Some(winner_actor.as_str()),
            "permission",
            "perm-request-1",
            10,
        )
        .await
        .unwrap();

        let retry = || {
            resolve_permission_request(
                &orch,
                "perm-request-1",
                PermissionAnswer::from_operator(PermissionDecision::Deny, desktop_approval()),
            )
        };
        let (first, second) = tokio::join!(retry(), retry());
        let outcomes = [first.unwrap(), second.unwrap()];
        assert_eq!(
            outcomes.iter().filter(|outcome| !outcome.duplicate).count(),
            1,
            "only the action-lease winner may execute the permission effect"
        );
        assert!(
            outcomes
                .iter()
                .all(|outcome| outcome.prior.as_ref().is_some_and(|prior| {
                    prior.answer == "allow_session"
                        && prior.answered_by == "cairn://p/prj/1/1/parent"
                })),
            "a retry whose own deny was not recorded is told the winner: {outcomes:?}"
        );
        assert_eq!(perm_status(&orch).await.as_deref(), Some("allowed"));
        assert!(
            orch.containment_grants
                .session_holds_crossing("session-a", &session_key),
            "a retry that executes a persisted session winner must install its session grant"
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT resolution_actor FROM permission_requests WHERE id = 'perm-request-1'",
                    (),
                )
                .await
                .unwrap()
                .as_deref(),
            Some(winner_actor.as_str()),
            "the persisted winner, not the retrying caller, owns provenance"
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT CAST(attempt_count AS TEXT) FROM channel_ask_action WHERE action_ref = 'perm-request-1'",
                    (),
                )
                .await
                .unwrap()
                .as_deref(),
            Some("1")
        );
    }
    #[tokio::test]
    async fn persisted_authenticated_claim_accepts_only_matching_fresh_proof() {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        let approval = desktop_approval();
        let winner_actor = serde_json::to_string(approval.actor()).unwrap();
        crate::channels::ledger::claim_ask_resolution(
            &orch.db.local,
            "perm-request-1",
            "allow",
            AppearanceTransport::AuthenticatedDesktop,
            None,
            None,
            Some(&winner_actor),
            "permission",
            "perm-request-1",
            10,
        )
        .await
        .unwrap();

        let retry = || {
            resolve_permission_request(
                &orch,
                "perm-request-1",
                PermissionAnswer::from_operator(PermissionDecision::Deny, desktop_approval()),
            )
        };
        let (first, second) = tokio::join!(retry(), retry());
        let outcomes = [first.unwrap(), second.unwrap()];
        assert_eq!(
            outcomes.iter().filter(|outcome| !outcome.duplicate).count(),
            1,
            "only one matching retry may execute the stored winner"
        );
        assert!(
            outcomes
                .iter()
                .all(|outcome| outcome.prior.as_ref().is_some_and(|prior| {
                    prior.answer == "allow" && prior.answered_by == "the operator"
                })),
            "a retry that asked to deny is told the stored allow won: {outcomes:?}"
        );
        assert_eq!(
            perm_status(&orch).await.as_deref(),
            Some("allowed"),
            "the persisted decision, not the retry's decision, must execute"
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT CAST(attempt_count AS TEXT) FROM channel_ask_action WHERE action_ref = 'perm-request-1'",
                    (),
                )
                .await
                .unwrap()
                .as_deref(),
            Some("1")
        );
    }
    #[tokio::test]
    async fn persisted_authenticated_claim_rejects_mismatched_actor_or_transport_before_lease() {
        for (winner_transport, winner_actor) in [
            (
                AppearanceTransport::AuthenticatedDesktop,
                serde_json::to_string(&PrincipalRef::Machine {
                    device_id: "other-device".to_string(),
                })
                .unwrap(),
            ),
            (
                AppearanceTransport::AuthenticatedOperator,
                serde_json::to_string(desktop_approval().actor()).unwrap(),
            ),
        ] {
            let orch = test_orchestrator().await;
            seed_allow_all_permission(&orch).await;
            crate::channels::ledger::claim_ask_resolution(
                &orch.db.local,
                "perm-request-1",
                "allow",
                winner_transport,
                None,
                None,
                Some(&winner_actor),
                "permission",
                "perm-request-1",
                10,
            )
            .await
            .unwrap();

            // Another operator's unapplied answer is only theirs to apply. A
            // mismatched proof is told it already won rather than carrying it.
            let outcome = resolve_permission_request(
                &orch,
                "perm-request-1",
                PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval()),
            )
            .await
            .expect("a mismatched proof is told what won");
            assert!(outcome.duplicate);
            assert_eq!(
                outcome.prior,
                Some(PriorAnswer {
                    answer: "allow".to_string(),
                    answered_by: "the operator".to_string(),
                    applied: false,
                }),
                "mismatched fresh proof must not recover authenticated authority"
            );

            assert_eq!(perm_status(&orch).await.as_deref(), Some("pending"));
            assert_eq!(
                orch.db
                    .local
                    .query_opt_text(
                        "SELECT CAST(attempt_count AS TEXT) FROM channel_ask_action WHERE action_ref = 'perm-request-1'",
                        (),
                    )
                    .await
                    .unwrap()
                    .as_deref(),
                Some("0"),
                "a proof mismatch must fail before leasing or executing the effect"
            );
        }
    }
    fn agent_resource_answer(decision: PermissionDecision) -> PermissionAnswer {
        let (actor, appearance) = cairn_core_base::run_context::AuthenticatedAgent {
            home: "cairn://p/prj/1/1/parent".to_string(),
            run_id: "run-parent".to_string(),
            job_id: "job-parent".to_string(),
        }
        .appearance(1)
        .unwrap();
        PermissionAnswer::from_surface(decision, AnswerSurface::ResourcePatch)
            .with_authenticated_appearance(actor, appearance)
            .unwrap()
    }
    #[tokio::test]
    async fn an_agent_cannot_allow_a_stored_prompt_that_names_no_path() {
        for scope in [PermissionScope::Once, PermissionScope::Session] {
            let orch = test_orchestrator().await;
            seed_allow_all_permission(&orch).await;
            store_crossing(
                &orch,
                crate::authorization::fence::Crossing::shell_command(
                    "command blocked by the executor sandbox".to_string(),
                    "cat ~/.cairn/operator_auth_secret",
                ),
            )
            .await;

            resolve_permission_request(
                &orch,
                "perm-request-1",
                agent_resource_answer(PermissionDecision::Allow).with_containment_scope(scope),
            )
            .await
            .expect_err("a prompt that names no path is an operator's to allow");

            assert_eq!(
                perm_status(&orch).await.as_deref(),
                Some("pending"),
                "a refused escape records nothing and stays answerable"
            );
            assert!(
                orch.containment_grants.is_empty(),
                "a refused escape must not leave a session grant behind"
            );
        }
    }
    /// "The request is still pending for the operator" has to be true of the
    /// GATE, not just of the row.
    ///
    /// A channel reply claims the first-answer-wins resolution before anything
    /// asks whether that surface may make this decision. So an answer the domain
    /// then refuses used to keep winning the gate forever: the operator's own
    /// approval replayed the stored channel answer, hit the same refusal, and
    /// never got recorded — while the sweep re-derived that refusal every few
    /// seconds (CAIRN-4364). Parking withdraws the refused answer, which is what
    /// makes the operator's approval land.
    #[tokio::test]
    async fn an_operator_can_approve_after_a_channel_answer_was_refused() {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        store_crossing(
            &orch,
            crate::authorization::fence::Crossing::shell_command(
                "command blocked by the executor sandbox".to_string(),
                "cat ~/.cairn/operator_auth_secret",
            ),
        )
        .await;

        crate::channels::ledger::claim_ask_resolution(
            &orch.db.local,
            "perm-request-1",
            "allow",
            AppearanceTransport::ChannelReply,
            Some("imessage"),
            Some("imessage:+15551234567"),
            Some("+15551234567"),
            "permission",
            "perm-request-1",
            10,
        )
        .await
        .unwrap();
        let winner =
            crate::channels::ledger::resolution_for_action(&orch.db.local, "perm-request-1")
                .await
                .unwrap()
                .unwrap();
        let lease = crate::channels::ledger::try_lease_ask_action(
            &orch.db.local,
            "perm-request-1",
            11,
            100,
        )
        .await
        .unwrap()
        .unwrap();

        let refusal = resolve_permission_request_domain(
            &orch,
            "perm-request-1",
            recovered_permission_answer(PermissionDecision::Allow, &winner).unwrap(),
        )
        .await
        .expect_err("a channel reply cannot allow a prompt that names no path");
        assert!(
            crate::channels::ledger::is_operator_pending_refusal(&refusal),
            "the refusal has to say it is waiting on a person: {refusal}"
        );
        assert_eq!(
            crate::channels::ledger::record_ask_action_failure(
                &orch.db.local,
                &lease,
                &refusal,
                12
            )
            .await
            .unwrap(),
            crate::channels::ledger::AskActionFailure::Parked,
            "the ledger recognizes this refusal without being told"
        );

        resolve_permission_request(
            &orch,
            "perm-request-1",
            PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval()),
        )
        .await
        .expect("the operator the prompt was waiting for may answer it");

        assert_eq!(perm_status(&orch).await.as_deref(), Some("allowed"));
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT winner_surface FROM channel_ask_resolution WHERE action_ref = 'perm-request-1'",
                    (),
                )
                .await
                .unwrap()
                .as_deref(),
            Some("authenticated_desktop"),
            "the decision that executed is the one the gate records"
        );
    }
    /// An authenticated parent with an allow fence may delegate a bounded path
    /// crossing to its child without granting an escape from the sandbox.
    #[tokio::test]
    async fn an_ancestor_with_an_allow_fence_can_approve_a_path_scoped_crossing() {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        store_crossing(
            &orch,
            crate::authorization::fence::Crossing::shell_path(
                std::path::Path::new("/tmp/outside.txt"),
                "touch /tmp/outside.txt",
            ),
        )
        .await;

        resolve_permission_request(
            &orch,
            "perm-request-1",
            agent_resource_answer(PermissionDecision::Allow),
        )
        .await
        .expect("a parent may delegate a path crossing within its own fence");

        assert_eq!(perm_status(&orch).await.as_deref(), Some("allowed"));
    }
    #[tokio::test]
    async fn an_ancestor_path_allow_requires_its_own_fence_or_exact_session_grant() {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        orch.db
            .local
            .execute(
                "UPDATE executions SET snapshot = replace(snapshot, ?1, ?2) WHERE id = 'execution-1'",
                params![r#""fence":"allow""#, r#""fence":"ask""#],
            )
            .await
            .unwrap();
        let crossing = crate::authorization::fence::Crossing::shell_path(
            std::path::Path::new("/tmp/outside.txt"),
            "touch /tmp/outside.txt",
        );
        let detail = parse_crossing_detail(&crossing.stored_tool_input_for_test()).unwrap();
        store_crossing(&orch, crossing).await;

        resolve_permission_request(
            &orch,
            "perm-request-1",
            agent_resource_answer(PermissionDecision::Allow),
        )
        .await
        .expect_err("ancestry alone must not create an effective path grant");
        assert_eq!(perm_status(&orch).await.as_deref(), Some("pending"));
        assert!(orch.containment_grants.is_empty());

        orch.containment_grants
            .grant_crossing("session-parent", "unrelated-crossing");
        resolve_permission_request(
            &orch,
            "perm-request-1",
            agent_resource_answer(PermissionDecision::Allow),
        )
        .await
        .expect_err("a different session crossing does not confer this effect");
        assert_eq!(perm_status(&orch).await.as_deref(), Some("pending"));

        orch.containment_grants
            .grant_crossing("session-parent", detail.session_key().unwrap());
        resolve_permission_request(
            &orch,
            "perm-request-1",
            agent_resource_answer(PermissionDecision::Allow),
        )
        .await
        .expect("an ancestor may delegate its existing exact crossing grant");
        assert_eq!(perm_status(&orch).await.as_deref(), Some("allowed"));
    }
    /// Whether `run_id` gets `crossing` from the fence without anyone being
    /// asked. A crossing nothing grants files a prompt and waits on it, which
    /// the bound cuts short.
    async fn fence_answers_without_asking(
        orch: &Orchestrator,
        run_id: &str,
        tool_use_id: &str,
        crossing: crate::authorization::fence::Crossing,
    ) -> bool {
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/wt".to_string(),
            run_id: Some(run_id.to_string()),
            tool: "write".to_string(),
            tool_use_id: Some(tool_use_id.to_string()),
            payload: serde_json::json!({}),
            origin: None,
            callback_id: None,
        };
        matches!(
            tokio::time::timeout(
                std::time::Duration::from_millis(500),
                crate::authorization::fence::raise_fence(
                    orch,
                    run_id,
                    Fence::Ask,
                    &request,
                    crossing
                ),
            )
            .await,
            Ok(crate::authorization::fence::FenceDecision::Allow)
        )
    }
    /// An operator's "allow for this session" answers the session it was given
    /// to. Another agent's session raising the same crossing is still asked.
    #[tokio::test]
    async fn a_session_crossing_grant_answers_only_its_own_session() {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        seed_two_sessions(&orch).await;
        let crossing = || {
            crate::authorization::fence::Crossing::write_outside(std::path::Path::new("/outside/a"))
        };
        store_crossing(&orch, crossing()).await;

        resolve_permission_request(
            &orch,
            "perm-request-1",
            PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval())
                .with_containment_scope(PermissionScope::Session),
        )
        .await
        .expect("the operator allows the crossing for session A");

        assert!(
            fence_answers_without_asking(&orch, "run-1", "tool-2", crossing()).await,
            "session A reuses its own grant"
        );
        assert!(
            !fence_answers_without_asking(&orch, "run-parent", "tool-3", crossing()).await,
            "session B must not be answered by session A's grant"
        );
    }
    /// A `once` approval answers the one call it was given for, while that call
    /// is re-dispatched: not another call of the same session, not another
    /// session's call, and nothing once it is released.
    #[tokio::test]
    async fn a_once_crossing_grant_answers_only_its_call_while_held() {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        seed_two_sessions(&orch).await;
        let crossing = || {
            crate::authorization::fence::Crossing::write_outside(std::path::Path::new("/outside/a"))
        };
        let approved = McpCallbackRequest {
            run_id: Some("run-1".to_string()),
            tool_use_id: Some("tool-1".to_string()),
            ..Default::default()
        };

        let held = orch.containment_grants.admit_once(
            super::containment_grants::CallId::of(&approved).unwrap(),
            &crossing().descriptor,
        );
        assert!(
            fence_answers_without_asking(&orch, "run-1", "tool-1", crossing()).await,
            "the approved call is answered"
        );
        assert!(
            !fence_answers_without_asking(&orch, "run-1", "tool-2", crossing()).await,
            "another call of the same session is asked"
        );
        assert!(
            !fence_answers_without_asking(&orch, "run-parent", "tool-1", crossing()).await,
            "another session's call is asked, even under the same tool use id"
        );

        drop(held);
        assert!(
            !fence_answers_without_asking(&orch, "run-1", "tool-1", crossing()).await,
            "a released approval answers nothing"
        );
        assert!(orch.containment_grants.is_empty());
    }
    /// A session's grants end with it, and the sweep that ends them leaves an
    /// open session's alone.
    #[tokio::test]
    async fn a_sessions_grants_are_gone_after_it_ends() {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        seed_two_sessions(&orch).await;
        let crossing = || {
            crate::authorization::fence::Crossing::write_outside(std::path::Path::new("/outside/a"))
        };
        let grants = &orch.containment_grants;
        grants.grant_crossing("session-a", &crossing().descriptor);
        grants.grant_tool("session-a", "mcp__deploy__ship");
        grants.grant_crossing("session-parent", "/outside/b");

        super::containment_grants::prune_ended_sessions(&orch).await;
        assert!(
            fence_answers_without_asking(&orch, "run-1", "tool-2", crossing()).await,
            "an open session keeps its grants"
        );

        orch.db
            .local
            .execute(
                "UPDATE sessions SET status = 'closed' WHERE id = 'session-a'",
                (),
            )
            .await
            .unwrap();
        super::containment_grants::prune_ended_sessions(&orch).await;

        assert!(!grants.session_holds_crossing("session-a", &crossing().descriptor));
        assert!(!grants.session_holds_tool("session-a", "mcp__deploy__ship"));
        assert!(
            !fence_answers_without_asking(&orch, "run-1", "tool-3", crossing()).await,
            "an ended session's grant answers nothing"
        );
        assert!(
            grants.session_holds_crossing("session-parent", "/outside/b"),
            "another session's grants outlive it"
        );
    }
    #[tokio::test]
    async fn nonoperator_answers_require_authenticated_strict_ancestor_provenance() {
        for decision in [PermissionDecision::Allow, PermissionDecision::Deny] {
            for case in [
                "unattributed",
                "raw-uri",
                "self",
                "unrelated",
                "forged-home",
            ] {
                let orch = test_orchestrator().await;
                seed_allow_all_permission(&orch).await;
                let mut answer =
                    PermissionAnswer::from_surface(decision, AnswerSurface::ResourcePatch);
                match case {
                    "unattributed" => {}
                    "raw-uri" => {
                        answer = answer.with_actor("cairn://p/prj/1/1/parent");
                    }
                    "self" => {
                        let agent = cairn_core_base::run_context::authenticated_agent_for_run(
                            &orch.db, "run-1",
                        )
                        .await
                        .unwrap();
                        let (actor, appearance) = agent.appearance(1).unwrap();
                        answer = answer
                            .with_authenticated_appearance(actor, appearance)
                            .unwrap();
                    }
                    "unrelated" => {
                        orch.db
                            .local
                            .execute(
                                "UPDATE jobs SET parent_job_id = NULL WHERE id = 'job-1'",
                                (),
                            )
                            .await
                            .unwrap();
                        answer = agent_resource_answer(decision);
                    }
                    "forged-home" => {
                        let agent = cairn_core_base::run_context::AuthenticatedAgent {
                            home: "cairn://p/prj/1/1/other".to_string(),
                            run_id: "run-parent".to_string(),
                            job_id: "job-parent".to_string(),
                        };
                        let (actor, appearance) = agent.appearance(1).unwrap();
                        answer = answer
                            .with_authenticated_appearance(actor, appearance)
                            .unwrap();
                    }
                    _ => unreachable!(),
                }
                resolve_permission_request(&orch, "perm-request-1", answer)
                    .await
                    .expect_err("a nonoperator must prove strict persisted ancestry");
                assert_eq!(
                    perm_status(&orch).await.as_deref(),
                    Some("pending"),
                    "{case}"
                );
                assert!(orch.containment_grants.is_empty(), "{case}");
                assert!(
                    crate::channels::ledger::resolution_for_action(
                        &orch.db.local,
                        "perm-request-1"
                    )
                    .await
                    .unwrap()
                    .is_none(),
                    "{case}: refused provenance must not claim the first-answer gate"
                );
            }
        }
    }
    /// Only a fence crossing is delegable to an ancestor. A tool prompt is the
    /// operator's to answer on every backend, even when a Codex session
    /// approval already covers the very tool.
    #[tokio::test]
    async fn an_ancestor_cannot_allow_a_tool_prompt() {
        for backend in ["claude", "codex"] {
            let orch = test_orchestrator().await;
            seed_allow_all_permission(&orch).await;
            orch.db
                .local
                .execute(
                    "UPDATE sessions SET backend = ?1 WHERE id = 'session-parent'",
                    params![backend],
                )
                .await
                .unwrap();
            orch.containment_grants
                .grant_tool("session-parent", "mcp__cairn__read");

            let refusal = resolve_permission_request(
                &orch,
                "perm-request-1",
                agent_resource_answer(PermissionDecision::Allow),
            )
            .await
            .expect_err("a tool prompt is the operator's to allow");
            assert!(
                refusal.contains("own effective grants"),
                "{backend}: {refusal}"
            );
            assert_eq!(
                perm_status(&orch).await.as_deref(),
                Some("pending"),
                "{backend}"
            );
            assert!(crate::channels::ledger::resolution_for_action(
                &orch.db.local,
                "perm-request-1",
            )
            .await
            .unwrap()
            .is_none());
        }
    }
    /// An agent may not give itself the sensitive-read denylist, through a `run`
    /// read crossing, the `read` verb's, or a write whose path overlaps the list.
    /// It may still deny one, and an operator may allow one.
    #[tokio::test]
    async fn an_agent_cannot_allow_a_crossing_that_opens_the_sensitive_denylist() {
        use crate::authorization::fence::Crossing;
        let key = cairn_core_base::services::sandbox::default_deny_read()
            .into_iter()
            .next()
            .expect("the built-in denylist has entries")
            .join("id_ed25519");
        type MakeCrossing = fn(&std::path::Path) -> Crossing;
        let cases: [(&str, MakeCrossing); 3] = [
            ("run read", |path| {
                Crossing::for_denied_item(
                    Some(path),
                    Some(&cairn_common::executor_protocol::CrossingRerun::Widened {
                        access: cairn_common::executor_protocol::CrossingAccess::Read,
                    }),
                    "cat",
                    "cat key",
                    None,
                )
            }),
            ("read verb", Crossing::read_denied),
            ("overlapping write", Crossing::write_outside),
        ];
        for (case, crossing) in cases {
            for scope in [PermissionScope::Once, PermissionScope::Session] {
                let orch = test_orchestrator().await;
                seed_allow_all_permission(&orch).await;
                store_crossing(&orch, crossing(&key)).await;

                resolve_permission_request(
                    &orch,
                    "perm-request-1",
                    agent_resource_answer(PermissionDecision::Allow).with_containment_scope(scope),
                )
                .await
                .expect_err("the denylist is an operator's to open");
                assert_eq!(
                    perm_status(&orch).await.as_deref(),
                    Some("pending"),
                    "{case}"
                );
                assert!(
                    orch.containment_grants.is_empty(),
                    "{case}: a refused answer leaves no grant"
                );

                resolve_permission_request(
                    &orch,
                    "perm-request-1",
                    agent_resource_answer(PermissionDecision::Deny),
                )
                .await
                .unwrap_or_else(|error| panic!("{case}: an agent may deny: {error}"));
                assert_eq!(
                    perm_status(&orch).await.as_deref(),
                    Some("denied"),
                    "{case}"
                );
            }
        }
    }
    /// An agent may not approve its own way into Cairn's state through any verb.
    /// `Crossing::write_outside` is what the `write` verb raises, and it builds
    /// no policy for `grant_crossing` to refuse, so this gate is what stops it.
    /// An operator may allow one, and an agent may still deny one.
    #[tokio::test]
    async fn only_an_operator_may_allow_a_crossing_into_cairns_own_state() {
        use crate::authorization::fence::Crossing;
        let own_home = cairn_common::paths::cairn_home().join("agents/builder.yaml");
        let cases: [(&str, Crossing); 4] = [
            (
                "write verb, a file in a home",
                Crossing::write_outside(std::path::Path::new("/Users/dev/.cairn/agents/x.yaml")),
            ),
            (
                "write verb, this process's home",
                Crossing::write_outside(&own_home),
            ),
            (
                "write verb, a home itself",
                Crossing::write_outside(std::path::Path::new("/home/dev/.cairn-exec")),
            ),
            (
                "run, another job's cell",
                Crossing::shell_path(
                    std::path::Path::new("/mnt/b/build-slots/cairn/slot-9/src/lib.rs"),
                    "touch x",
                ),
            ),
        ];
        for (case, crossing) in cases {
            let orch = test_orchestrator().await;
            seed_allow_all_permission(&orch).await;
            store_crossing(&orch, crossing.clone()).await;

            let reference = "cairn://p/prj/1/1/parent/task/agent/permissions/perm-1";
            let push = crate::orchestrator::attention_push::Push {
                id: "permission-push".into(),
                recipient: "job-parent".into(),
                content_ref: reference.into(),
                wake: crate::orchestrator::attention_push::Wake::Wake,
                boundary: crate::orchestrator::attention_push::Boundary::Event,
                key: format!("permission:{reference}"),
                created_at: 1,
                delivered_event_id: None,
                generation: 1,
            };
            let notice =
                crate::orchestrator::attention_delivery::render_push_resolved(&orch, &push).await;
            assert!(
                notice.contains("Only the operator can allow this request."),
                "{notice}"
            );
            assert!(
                notice.contains("deny it and include a reason or workaround"),
                "{notice}"
            );

            resolve_permission_request(
                &orch,
                "perm-request-1",
                agent_resource_answer(PermissionDecision::Allow)
                    .with_containment_scope(PermissionScope::Session),
            )
            .await
            .expect_err("Cairn's own state is an operator's to open");
            assert_eq!(
                perm_status(&orch).await.as_deref(),
                Some("pending"),
                "{case}"
            );
            assert!(
                orch.containment_grants.is_empty(),
                "{case}: a refused answer leaves no grant"
            );

            resolve_permission_request(
                &orch,
                "perm-request-1",
                PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval()),
            )
            .await
            .unwrap_or_else(|error| panic!("{case}: an operator may allow: {error}"));
            assert_eq!(
                perm_status(&orch).await.as_deref(),
                Some("allowed"),
                "{case}"
            );
            let notice =
                crate::orchestrator::attention_delivery::render_push_resolved(&orch, &push).await;
            assert!(notice.contains(reference), "{notice}");
            assert!(
                !notice.contains("Only the operator can allow this request."),
                "{notice}"
            );

            let orch = test_orchestrator().await;
            seed_allow_all_permission(&orch).await;
            store_crossing(&orch, crossing).await;
            resolve_permission_request(
                &orch,
                "perm-request-1",
                agent_resource_answer(PermissionDecision::Deny),
            )
            .await
            .unwrap_or_else(|error| panic!("{case}: an agent may deny: {error}"));
            assert_eq!(
                perm_status(&orch).await.as_deref(),
                Some("denied"),
                "{case}"
            );
        }
    }
    /// A prompt written before the path/command kinds were split is treated as
    /// an escape rather than as a crossing.
    ///
    /// Pending prompts are durable and nothing expires them, so an agent
    /// suspended on a command crossing when the app is upgraded resumes
    /// afterwards facing a row tagged with the old ambiguous kind. Reading that
    /// as path-scoped would hand it the exact escape this gate exists to stop,
    /// through the exact surface it holds, on the exact prompt it is waiting on.
    #[tokio::test]
    async fn a_legacy_crossing_tag_is_treated_as_an_escape() {
        // The descriptor deliberately begins with `/`: a shape heuristic would
        // read this as a path and fail open on precisely the dangerous case.
        let legacy = serde_json::json!({
            "kind": "shell_escape",
            "verb": "run",
            "descriptor": "/bin/cat /Users/x/.cairn/operator_auth_secret",
            "summary": "command blocked by the executor sandbox",
            "request": {
                "cwd": "/wt", "run_id": "run-1", "tool": "run",
                "tool_use_id": "tool-1", "payload": {}
            }
        })
        .to_string()
        .replace('\'', "''");

        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        orch.db
            .local
            .execute_script(format!(
                "UPDATE permission_requests SET tool_input = '{legacy}' \
                 WHERE id = 'perm-request-1'"
            ))
            .await
            .unwrap();

        resolve_permission_request(
            &orch,
            "perm-request-1",
            agent_resource_answer(PermissionDecision::Allow),
        )
        .await
        .expect_err("a legacy command crossing must not be self-approvable");
        assert_eq!(perm_status(&orch).await.as_deref(), Some("pending"));
    }
    /// A stored escape, as an earlier build raised one for a command the
    /// sandbox blocked without reporting a path.
    fn stored_escape() -> crate::authorization::fence::Crossing {
        crate::authorization::fence::Crossing::shell_command(
            "command blocked by the executor sandbox".to_string(),
            "make check > /var/tmp/check.log",
        )
    }
    async fn perm_column(orch: &Orchestrator, column: &str) -> Option<String> {
        orch.db
            .local
            .query_opt_text(
                format!("SELECT {column} FROM permission_requests WHERE id = 'perm-request-1'"),
                (),
            )
            .await
            .unwrap()
    }
    async fn tool_results(orch: &Orchestrator) -> i64 {
        orch.db
            .local
            .query_one(
                "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap()
    }
    /// cairn/5529's specimen: the operator's desktop allowed the escape, then
    /// the parent thread's deny arrived. That deny was refused with "cannot
    /// reconstruct AuthenticatedDesktop permission authority", which read as
    /// the thread lacking authority to deny. It is told what won instead.
    #[tokio::test]
    async fn a_late_deny_after_the_operators_allow_is_told_what_won() {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        store_crossing(&orch, stored_escape()).await;
        resolve_permission_request(
            &orch,
            "perm-request-1",
            PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval()),
        )
        .await
        .expect("the operator allows first");
        let results_before = tool_results(&orch).await;

        let outcome = resolve_permission_request(
            &orch,
            "perm-request-1",
            agent_resource_answer(PermissionDecision::Deny)
                .with_note("write it under $TMPDIR instead"),
        )
        .await
        .expect("a late deny is a duplicate, not an authority failure");

        assert!(outcome.duplicate);
        outcome.prior.expect("the late answerer learns what won");
        assert_eq!(perm_status(&orch).await.as_deref(), Some("allowed"));
        assert_eq!(
            perm_column(&orch, "resolution_surface").await.as_deref(),
            Some("authenticated_desktop"),
            "the late answer is not recorded over the winner"
        );
        assert_eq!(
            tool_results(&orch).await,
            results_before,
            "the late answer resumes nothing"
        );
    }
    /// The same race before the operator's answer has been applied. Only the
    /// operator's own retry can apply it, so a later answer neither replaces it
    /// nor fails trying to rebuild the operator's authority.
    #[tokio::test]
    async fn a_late_deny_while_the_operators_allow_is_unapplied_leaves_it_to_the_operator() {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        store_crossing(&orch, stored_escape()).await;
        let operator = serde_json::to_string(desktop_approval().actor()).unwrap();
        crate::channels::ledger::claim_ask_resolution(
            &orch.db.local,
            "perm-request-1",
            "allow",
            AppearanceTransport::AuthenticatedDesktop,
            None,
            None,
            Some(&operator),
            "permission",
            "perm-request-1",
            10,
        )
        .await
        .unwrap();

        let outcome = resolve_permission_request(
            &orch,
            "perm-request-1",
            agent_resource_answer(PermissionDecision::Deny),
        )
        .await
        .expect("a late deny is a duplicate, not an authority failure");

        assert!(outcome.duplicate);
        outcome
            .prior
            .expect("the winner is reported")
            .receipt("perm-1");
        assert_eq!(perm_status(&orch).await.as_deref(), Some("pending"));
        let winner =
            crate::channels::ledger::resolution_for_action(&orch.db.local, "perm-request-1")
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            (
                winner.answer.as_str(),
                winner.winner_surface.as_str(),
                winner.domain_resolved
            ),
            ("allow", "authenticated_desktop", false),
            "the agent's answer is not recorded and the operator's stays unapplied"
        );

        resolve_permission_request(
            &orch,
            "perm-request-1",
            PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval()),
        )
        .await
        .expect("the operator's own retry still applies it");
        assert_eq!(perm_status(&orch).await.as_deref(), Some("allowed"));
    }
    /// An agent's deny names the agent, not the operator, and its note reaches
    /// both a waiter that is still inline (through the broadcast) and the
    /// durable record.
    #[tokio::test]
    async fn an_agents_deny_names_its_denier_and_carries_its_note() {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        store_crossing(&orch, stored_escape()).await;
        let mut responses = orch.permission_responses.subscribe();

        resolve_permission_request(
            &orch,
            "perm-request-1",
            agent_resource_answer(PermissionDecision::Deny)
                .with_note("write it under $TMPDIR instead"),
        )
        .await
        .expect("an agent may deny an escape");

        let (request_id, broadcast) = responses.try_recv().expect("the inline waiter is woken");
        assert_eq!(request_id, "perm-request-1");
        assert_eq!(
            denial_text("the blocked command", &broadcast),
            "Denied by cairn://p/prj/1/1/parent: the blocked command\nMessage from \
             cairn://p/prj/1/1/parent: write it under $TMPDIR instead"
        );
        let stored: serde_json::Value =
            serde_json::from_str(&perm_column(&orch, "response").await.unwrap()).unwrap();
        assert_eq!(
            stored,
            serde_json::json!({
                "behavior": "deny",
                "message": "write it under $TMPDIR instead",
                "deniedBy": "cairn://p/prj/1/1/parent",
            })
        );
        let actor = perm_column(&orch, "resolution_actor").await.unwrap();
        assert_eq!(
            serde_json::from_str::<PrincipalRef>(&actor).unwrap(),
            PrincipalRef::Agent {
                node: "cairn://p/prj/1/1/parent".to_string(),
                run_id: Some("run-parent".to_string()),
            }
        );
    }
    #[test]
    fn a_denial_names_its_denier_and_reads_plainly_without_one() {
        assert_eq!(
            denial_text("s", r#"{"behavior":"deny","deniedBy":"the operator"}"#),
            "Denied by the operator: s"
        );
        // A row answered before the denier was recorded.
        assert_eq!(denial_text("s", r#"{"behavior":"deny"}"#), "Denied: s");
        assert_eq!(
            denial_text("s", r#"{"behavior":"deny","message":"use $TMPDIR"}"#),
            "Denied: s\nMessage: use $TMPDIR"
        );
        assert_eq!(
            answerer_label(
                AppearanceTransport::ChannelReply,
                Some("8771562567"),
                Some("telegram")
            ),
            "a reply on telegram"
        );
        assert_eq!(
            answerer_label(AppearanceTransport::AuthenticatedDesktop, None, None),
            "the operator"
        );
        assert_eq!(
            answerer_label(AppearanceTransport::LocalInvoke, None, None),
            "an unverified local caller"
        );
    }
    fn codex_mcp_request_input() -> String {
        serde_json::json!({
            "serverName": "cairn",
            "message": "Allow the cairn MCP server to run tool \"read\"?",
            "mode": "form",
            "requestedSchema": { "type": "object", "properties": {} },
            "_meta": {
                "codex_approval_kind": "mcp_tool_call",
                "persist": ["session", "always"],
                "tool_params": { "path": "/tmp/file.txt" }
            }
        })
        .to_string()
    }
    #[tokio::test]
    async fn an_allow_all_answer_sets_requesting_agent_fence_to_allow() {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;

        let outcome = resolve_permission_request(
            &orch,
            "perm-request-1",
            PermissionAnswer::allow_all(desktop_approval()),
        )
        .await
        .unwrap();
        assert!(outcome.withdrawn.is_none());
        assert_eq!(perm_status(&orch).await.as_deref(), Some("allowed"));

        let snapshot = orch
            .db
            .local
            .query_text(
                "SELECT snapshot FROM executions WHERE id = 'execution-1'",
                (),
            )
            .await
            .unwrap()
            .unwrap();
        let snapshot = crate::config::snapshot_migrate::load(&snapshot).unwrap();
        assert_eq!(snapshot.agents["agent-1"].fence, Some(Fence::Allow));
    }
    #[test]
    fn codex_command_execution_allow_uses_decision_shape() {
        let response = build_codex_permission_response("codex/command_execution", "{}", "allow");
        assert_eq!(response, serde_json::json!({ "decision": "accept" }));
    }
    #[test]
    fn codex_permissions_allow_uses_permissions_shape() {
        let response = build_codex_permission_response(
            "codex/permissions",
            r#"{"permissions":{"network":{"enabled":true},"fileSystem":{"read":["/tmp"],"write":null}}}"#,
            "allow",
        );
        assert_eq!(
            response,
            serde_json::json!({
                "permissions": {
                    "network": { "enabled": true },
                    "fileSystem": { "read": ["/tmp"], "write": null }
                },
                "scope": "turn"
            })
        );
    }
    #[test]
    fn codex_permissions_deny_grants_no_permissions() {
        let response = build_codex_permission_response(
            "codex/permissions",
            r#"{"permissions":{"network":{"enabled":true}}}"#,
            "deny",
        );
        assert_eq!(
            response,
            serde_json::json!({ "permissions": {}, "scope": "turn" })
        );
    }
    #[test]
    fn codex_mcp_elicitation_allow_uses_action_shape() {
        let response = build_codex_mcp_elicitation_response(&codex_mcp_request_input(), "allow");
        assert_eq!(
            response,
            serde_json::json!({ "action": "accept", "content": null, "_meta": null })
        );
    }
    #[test]
    fn codex_mcp_elicitation_deny_uses_decline_action_shape() {
        let response = build_codex_mcp_elicitation_response(&codex_mcp_request_input(), "deny");
        assert_eq!(
            response,
            serde_json::json!({ "action": "decline", "content": null, "_meta": null })
        );
    }
    /// A job with one session and run, and a predecessor turn in `state`.
    async fn seed_successor_lineage(orch: &Orchestrator, predecessor_state: &str) {
        orch.db
            .local
            .execute_script(format!(
                "
                INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws','Workspace',1,1);
                INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('project-1','ws','Project','prj','/tmp/project',1,1);
                INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
                 VALUES ('issue-1','project-1',1,'Issue','active',1,1);
                INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES ('execution-1','recipe-1','issue-1','project-1','running',1,1);
                INSERT INTO jobs(id, execution_id, issue_id, project_id, status, node_name, uri_segment, created_at, updated_at)
                 VALUES ('job-1','execution-1','issue-1','project-1','running','Agent','agent',1,1);
                INSERT INTO sessions(id, job_id, status, created_at, updated_at)
                 VALUES ('session-1','job-1','open',1,1);
                INSERT INTO runs(id, issue_id, project_id, job_id, session_id, status, created_at, updated_at)
                 VALUES ('run-1','issue-1','project-1','job-1','session-1','live',1,1);
                INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
                 VALUES ('turn-pred','session-1','run-1','job-1',1,'{predecessor_state}','user_message',1,1);
                UPDATE jobs SET current_session_id = 'session-1', current_turn_id = 'turn-pred' WHERE id = 'job-1';
                "
            ))
            .await
            .unwrap();
    }
    #[tokio::test]
    async fn inline_host_wait_stale_owner_preserves_answer_and_unwinds_pending_head() {
        use crate::agent_process::process::RunHandle;
        for kind in [HostWaitKind::Question, HostWaitKind::Permission] {
            let orch = test_orchestrator().await;
            seed_successor_lineage(&orch, "yielded").await;
            orch.db.local.execute_script(
                "UPDATE jobs SET execution_id = NULL WHERE id = 'job-1';
                 INSERT INTO prompts(id, run_id, job_id, turn_id, questions, response, created_at)
                   VALUES('question', 'run-1', 'job-1', 'turn-pred', '[]', 'kept answer', 1);
                 INSERT INTO permission_requests(id, run_id, job_id, turn_id, tool_use_id, tool_name, tool_input, status, response, created_at)
                   VALUES('permission', 'run-1', 'job-1', 'turn-pred', 'tu', 'Bash', '{}', 'allowed', 'kept permission answer', 1);"
            ).await.unwrap();
            let mut handle = RunHandle::test_handle(Some("session-1"), Some("job-1"));
            handle.begin_turn("turn-pred");
            orch.process_state
                .processes
                .lock()
                .unwrap()
                .register("run-1".into(), handle);
            let owner = orch
                .process_state
                .capture_turn_owner("run-1", "turn-pred")
                .unwrap();
            let successor = orch
                .db
                .local
                .write(|conn| {
                    Box::pin(async move {
                        ensure_host_wait_successor_conn(conn, "run-1", "turn-pred", kind).await
                    })
                })
                .await
                .unwrap();
            let HostWaitSuccessor::Successor { turn_id, .. } = successor else {
                panic!("pending successor");
            };
            // The callback's captured owner belongs to the previous registration,
            // even though the replacement serves the same logical turn id.
            let mut replacement = RunHandle::test_handle(Some("session-1"), Some("job-1"));
            replacement.begin_turn("turn-pred");
            orch.process_state
                .processes
                .lock()
                .unwrap()
                .register("run-1".into(), replacement);
            let replacement = orch
                .process_state
                .capture_turn_owner("run-1", "turn-pred")
                .unwrap();
            let derived_before = orch
                .db
                .local
                .write(|conn| {
                    Box::pin(async move {
                        crate::execution::advancement::recompute_job_status_conn(conn, "job-1")
                            .await
                    })
                })
                .await
                .unwrap();
            assert_eq!(
                derived_before.to_string(),
                "running",
                "the live run keeps this standalone job running"
            );
            // Idle is valid but cannot describe this live run. Cleanup must replace
            // this stale projection after releasing the launch lock.
            orch.db
                .local
                .execute("UPDATE jobs SET status = 'idle' WHERE id = 'job-1'", ())
                .await
                .unwrap();
            let before = orch
                .db
                .local
                .query_one("SELECT status FROM jobs WHERE id = 'job-1'", (), |row| {
                    row.text(0)
                })
                .await
                .unwrap();
            assert_eq!(before, "idle");
            assert_ne!(before, derived_before.to_string());
            let error = start_inline_host_wait_successor(
                &orch,
                &orch.db.local,
                "run-1",
                "turn-pred",
                Some(&owner),
                kind,
            )
            .await
            .unwrap_err();
            let id = if kind == HostWaitKind::Question {
                "question"
            } else {
                "permission"
            };
            record_resume_error(&orch, &orch.db.local, kind, id, &error).await;
            assert!(orch.process_state.is_turn_owner_current(&replacement));
            assert_eq!(owner.resolve_provider_owner(), owner);
            let (state, reason, run) = orch
                .db
                .local
                .query_one(
                    "SELECT state, end_reason, run_id FROM turns WHERE id = ?1",
                    params![turn_id.as_str()],
                    |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
                )
                .await
                .unwrap();
            assert_eq!(state, "cancelled");
            assert_eq!(
                reason.as_deref(),
                Some(kind.end_reason().to_string().as_str())
            );
            assert_eq!(run, None, "no successor was launched");
            assert_eq!(
                orch.db
                    .local
                    .query_one("SELECT COUNT(*) FROM runs", (), |row| row.i64(0),)
                    .await
                    .unwrap(),
                1
            );
            assert_eq!(
                orch.db
                    .local
                    .query_one(
                        "SELECT response FROM prompts WHERE id = 'question'",
                        (),
                        |row| row.text(0),
                    )
                    .await
                    .unwrap(),
                "kept answer"
            );
            assert_eq!(
                orch.db
                    .local
                    .query_one(
                        "SELECT response FROM permission_requests WHERE id = 'permission'",
                        (),
                        |row| row.text(0),
                    )
                    .await
                    .unwrap(),
                "kept permission answer"
            );
            let table = if kind == HostWaitKind::Question {
                "prompts"
            } else {
                "permission_requests"
            };
            assert_eq!(
                orch.db
                    .local
                    .query_opt_text(
                        format!("SELECT resume_error FROM {table} WHERE id = ?1"),
                        params![id],
                    )
                    .await
                    .unwrap()
                    .as_deref(),
                Some(error.as_str())
            );
            let expected = orch
                .db
                .local
                .write(|conn| {
                    Box::pin(async move {
                        crate::execution::advancement::recompute_job_status_conn(conn, "job-1")
                            .await
                    })
                })
                .await
                .unwrap();
            assert_eq!(
                orch.db
                    .local
                    .query_one("SELECT status FROM jobs WHERE id = 'job-1'", (), |row| row
                        .text(0),)
                    .await
                    .unwrap(),
                expected.to_string(),
                "cleanup re-derived the cancelled head after unlocking"
            );
            assert_ne!(
                before,
                expected.to_string(),
                "projection was stale before cleanup"
            );
            assert!(orch.job_launch_lock("job-1").try_lock().is_ok());
        }
    }
    #[tokio::test]
    async fn inline_host_wait_foreign_successor_delivers_without_rotation() {
        use crate::agent_process::process::RunHandle;
        for (answer, other) in [
            (HostWaitKind::Question, HostWaitKind::Permission),
            (HostWaitKind::Permission, HostWaitKind::Question),
        ] {
            let orch = test_orchestrator().await;
            seed_successor_lineage(&orch, "yielded").await;
            let mut handle = RunHandle::test_handle(Some("session-1"), Some("job-1"));
            handle.begin_turn("turn-pred");
            orch.process_state
                .processes
                .lock()
                .unwrap()
                .register("run-1".into(), handle);
            let owner = orch
                .process_state
                .capture_turn_owner("run-1", "turn-pred")
                .unwrap();
            let successor = orch
                .db
                .local
                .write(|conn| {
                    Box::pin(async move {
                        ensure_host_wait_successor_conn(conn, "run-1", "turn-pred", other).await
                    })
                })
                .await
                .unwrap();
            let HostWaitSuccessor::Successor { turn_id, .. } = successor else {
                panic!("sibling successor");
            };
            // Success here is the callers' signal to return the inline answer,
            // not an authorization to attach the sibling wait's continuation.
            start_inline_host_wait_successor(
                &orch,
                &orch.db.local,
                "run-1",
                "turn-pred",
                Some(&owner),
                answer,
            )
            .await
            .expect("a foreign successor must not swallow the inline answer");
            assert!(orch.process_state.is_turn_owner_current(&owner));
            assert_eq!(owner.resolve_provider_owner(), owner);
            let (state, run, reason) = orch
                .db
                .local
                .query_one(
                    "SELECT state, run_id, start_reason FROM turns WHERE id = ?1",
                    params![turn_id.as_str()],
                    |row| Ok((row.text(0)?, row.opt_text(1)?, row.text(2)?)),
                )
                .await
                .unwrap();
            assert_eq!(state, "pending");
            assert_eq!(run, None);
            assert_eq!(reason, other.start_reason().to_string());
            assert_eq!(
                orch.db
                    .local
                    .query_one("SELECT COUNT(*) FROM turns", (), |row| row.i64(0),)
                    .await
                    .unwrap(),
                2,
                "the foreign answer mints no second successor"
            );
        }
    }
    async fn successor_for(orch: &Orchestrator, run_id: &str) -> HostWaitSuccessor {
        let run_id = run_id.to_string();
        orch.db
            .local
            .write(|conn| {
                let run_id = run_id.clone();
                Box::pin(async move {
                    ensure_host_wait_successor_conn(
                        conn,
                        &run_id,
                        "turn-pred",
                        HostWaitKind::Permission,
                    )
                    .await
                })
            })
            .await
            .unwrap()
    }
    #[tokio::test]
    async fn a_yielded_predecessor_mints_a_pending_successor_without_starting_it() {
        let orch = test_orchestrator().await;
        seed_successor_lineage(&orch, "yielded").await;

        let HostWaitSuccessor::Successor {
            turn_id,
            inserted,
            state,
        } = successor_for(&orch, "run-1").await
        else {
            panic!("a yielded predecessor mints a successor");
        };
        assert!(inserted);
        assert_eq!(state, TurnState::Pending);
        let (stored_state, run_id, reason, current) = orch
            .db
            .local
            .query_one(
                "SELECT t.state, t.run_id, t.start_reason, j.current_turn_id \
                 FROM turns t JOIN jobs j ON j.id = t.job_id WHERE t.id = ?1",
                params![turn_id.as_str()],
                |row| {
                    Ok((
                        row.text(0)?,
                        row.opt_text(1)?,
                        row.text(2)?,
                        row.opt_text(3)?,
                    ))
                },
            )
            .await
            .unwrap();
        assert_eq!(stored_state, "pending", "minting never starts the turn");
        assert_eq!(
            run_id, None,
            "an unstarted successor is bound to no run yet"
        );
        assert_eq!(reason, "permission_response");
        assert_eq!(current.as_deref(), Some(turn_id.as_str()));
    }
    #[tokio::test]
    async fn an_open_provider_turn_mints_nothing() {
        let orch = test_orchestrator().await;
        seed_successor_lineage(&orch, "running").await;

        assert_eq!(
            successor_for(&orch, "run-1").await,
            HostWaitSuccessor::ProviderTurnOpen
        );
        assert_eq!(
            orch.db
                .local
                .query_one("SELECT COUNT(*) FROM turns", (), |row| row.i64(0))
                .await
                .unwrap(),
            1
        );
    }
    #[tokio::test]
    async fn a_sibling_answer_reuses_the_existing_successor() {
        let orch = test_orchestrator().await;
        seed_successor_lineage(&orch, "yielded").await;
        let HostWaitSuccessor::Successor { turn_id: first, .. } =
            successor_for(&orch, "run-1").await
        else {
            panic!("first answer mints");
        };
        orch.db
            .local
            .execute(
                "UPDATE turns SET state = 'running', run_id = 'run-1' WHERE id = ?1",
                params![first.as_str()],
            )
            .await
            .unwrap();

        assert_eq!(
            successor_for(&orch, "run-1").await,
            HostWaitSuccessor::Successor {
                turn_id: first,
                inserted: false,
                state: TurnState::Running,
            },
            "a second answer for the same predecessor mints nothing"
        );
    }
    #[tokio::test]
    async fn a_busy_job_and_a_foreign_successor_are_not_adopted() {
        let orch = test_orchestrator().await;
        seed_successor_lineage(&orch, "yielded").await;
        orch.db
            .local
            .execute(
                "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at) \
                 VALUES ('turn-other','session-1','run-1','job-1',2,'running','user_message',1,1)",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            successor_for(&orch, "run-1").await,
            HostWaitSuccessor::JobBusy {
                active_turn_id: "turn-other".to_string()
            }
        );

        orch.db
            .local
            .execute(
                "UPDATE turns SET predecessor_id = 'turn-pred', state = 'complete' WHERE id = 'turn-other'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            successor_for(&orch, "run-1").await,
            HostWaitSuccessor::ForeignSuccessor {
                turn_id: "turn-other".to_string()
            },
            "a steer that already continued the predecessor is not this answer's turn"
        );
    }
    #[tokio::test]
    async fn a_run_without_a_job_is_unowned() {
        let orch = test_orchestrator().await;
        seed_successor_lineage(&orch, "yielded").await;
        orch.db
            .local
            .execute(
                "INSERT INTO runs(id, issue_id, project_id, status, created_at, updated_at) \
                 VALUES ('run-chat','issue-1','project-1','live',1,1)",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            successor_for(&orch, "run-chat").await,
            HostWaitSuccessor::Unowned
        );
        use cairn_common::authorization::{
            AuthorityAction, AuthorityAudience, AuthorityMutation, AuthorityPlace,
            AuthorityPrincipal, AuthorityReason, AuthorityRequest, AuthorityScope,
        };
        let mut detail = crate::authorization::authority_prompt::AuthorityPromptDetail::new(
            "write",
            &AuthorityRequest::new(
                AuthorityScope::new(
                    AuthorityPlace::ExecutionQueue {
                        workspace_id: "default".into(),
                    },
                    AuthorityAction::Write,
                ),
                AuthorityMutation::Update,
                "move execution".into(),
            ),
            AuthorityReason::QueueReorderAcrossThreads,
            AuthorityPrincipal::default(),
            AuthorityAudience::workspace("default"),
            McpCallbackRequest::default(),
        );
        detail.queue_move_ask = true;
        orch.db.local.execute(
            "INSERT INTO permission_requests(id,run_id,tool_use_id,tool_name,tool_input,status,created_at)
             VALUES('independent','run-1','independent','write',?1,'pending',1)",
            [serde_json::to_string(&detail).unwrap()],
        ).await.unwrap();
        assert!(
            !has_pending_permission_request(&orch.db.local, "run-1")
                .await
                .unwrap(),
            "a queue ask cannot suppress a different wait's resumed result"
        );
        detail.queue_move_ask = false;
        orch.db
            .local
            .execute(
                "UPDATE permission_requests SET tool_input=?1 WHERE id='independent'",
                [serde_json::to_string(&detail).unwrap()],
            )
            .await
            .unwrap();
        assert!(
            has_pending_permission_request(&orch.db.local, "run-1")
                .await
                .unwrap(),
            "ordinary authority prompts still own their suspended continuation"
        );
    }
    #[test]
    fn permission_response_does_not_cold_resume_when_inline_waiter_was_present() {
        let resume = PermissionResponseResume {
            run_id: "run-1".to_string(),
            session_id: Some("session-1".to_string()),
            issue_id: None,
            predecessor_turn_id: Some("turn-1".to_string()),
            successor: Some(HostWaitSuccessor::Successor {
                turn_id: "turn-2".to_string(),
                inserted: true,
                state: TurnState::Pending,
            }),
            job_id: Some("job-1".to_string()),
            duplicate: false,
            withdrawn_notice: None,
        };

        assert!(should_resume_permission_response(None, &resume, false));
        assert!(!should_resume_permission_response(None, &resume, true));
    }
    /// A fenced `run` item's crossing stores how its call was read, and the
    /// approval's replay reply carries those lines once. The stored request is
    /// the call as already read, so the replay reports none of them itself.
    #[test]
    fn a_fenced_run_crossing_carries_its_calls_notes_to_the_replay_reply() {
        let line = "Adjusted: `executor` \"linux\" \u{2192} {\"os\":\"linux\"} (r).".to_string();
        let crossing = crate::authorization::fence::Crossing::for_denied_item(
            Some(std::path::Path::new("/outside")),
            Some(&cairn_common::executor_protocol::CrossingRerun::Widened {
                access: cairn_common::executor_protocol::CrossingAccess::Write,
            }),
            "sh -c",
            "touch /outside",
            None,
        )
        .with_call_notes(vec![line.clone()]);
        let detail = parse_crossing_detail(&crossing.stored_tool_input_for_test())
            .expect("a run crossing parses");
        assert_eq!(detail.call_notes, [line.as_str()]);
        let reply = cairn_common::adjustment::with_rendered("ran".into(), &detail.call_notes);
        assert_eq!(reply, format!("ran\n{line}"));

        let bare = crate::authorization::fence::Crossing::read_denied(std::path::Path::new("/x"));
        let stored = bare.stored_tool_input_for_test();
        assert!(!stored.contains("call_notes"), "{stored}");
        assert!(parse_crossing_detail(&stored)
            .unwrap()
            .call_notes
            .is_empty());
    }
    /// A denied fenced `run` crossing ends its call too, and the batch's own
    /// answer was only the suspension marker, so the denial the agent receives
    /// carries how its call was read, once, and stays an error.
    #[tokio::test]
    async fn a_denied_fenced_run_crossing_answers_with_its_calls_notes() {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        let line = "Adjusted: executor shorthand canary (r).".to_string();
        let tool_input = crate::authorization::fence::Crossing::for_denied_item(
            Some(std::path::Path::new("/outside")),
            Some(&cairn_common::executor_protocol::CrossingRerun::Widened {
                access: cairn_common::executor_protocol::CrossingAccess::Write,
            }),
            "sh -c",
            "touch /outside",
            None,
        )
        .with_call_notes(vec![line.clone()])
        .stored_tool_input_for_test();
        let detail = parse_crossing_detail(&tool_input).expect("a run crossing parses");
        let record = PermissionRequestRecord {
            id: "perm-request-1".into(),
            run_id: "run-parent".into(),
            tool_use_id: "tool-1".into(),
            tool_name: "mcp__cairn__run".into(),
            tool_input,
            status: "denied".into(),
            response: None,
            created_at: 1,
        };
        // The lineage's one run with a session; it seeds no turns.
        let resume = PermissionResponseResume {
            run_id: "run-parent".to_string(),
            session_id: Some("session-parent".to_string()),
            issue_id: None,
            predecessor_turn_id: None,
            successor: None,
            job_id: Some("job-parent".to_string()),
            duplicate: false,
            withdrawn_notice: None,
        };
        let receipt = cairn_db::models::ResolutionReceipt {
            id: None,
            surface: "resource_patch".into(),
            provider: None,
            conversation: None,
            actor: None,
            resolved_at: 1,
        };
        // With no successor turn the resume ends in an error after storing
        // the answer; the stored answer is what this test reads.
        let resumed = resume_suspended_permission(
            &orch,
            &orch.db.local,
            &record,
            &resume,
            r#"{"behavior":"deny"}"#,
            Some(&detail),
            None,
            None,
            PermissionDecision::Deny,
            PermissionScope::Once,
            &receipt,
        )
        .await;
        let data = orch
            .db
            .local
            .query_one(
                "SELECT data FROM events WHERE event_type = 'tool_result' ORDER BY rowid DESC LIMIT 1",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap_or_else(|error| panic!("no answer stored ({error:?}); resume said {resumed:?}"));
        let event: serde_json::Value = serde_json::from_str(&data).unwrap();
        let reply = event["toolResult"].as_str().unwrap_or_default();
        assert!(reply.contains("the sandbox refused a write"), "{data}");
        assert_eq!(reply.matches(&line).count(), 1, "{data}");
        assert_eq!(event["isError"], true, "{data}");
    }
    #[test]
    fn terminal_origin_permission_response_never_resumes_agent_turn() {
        // `shell_command_escape`, matching what this fixture actually is: the
        // descriptor is a normalized command, not a resolved path. It read
        // `shell_escape` before the two kinds were split, which is a shape the
        // system no longer writes.
        let detail = serde_json::json!({
            "kind": "shell_command_escape",
            "verb": "run",
            "descriptor": "ps aux",
            "summary": "command blocked by the worktree sandbox: ps aux",
            "origin": "terminal",
            "request": {
                "cwd": "/scratch/run-1",
                "run_id": "r1",
                "tool": "run",
                "payload": {"commands": [{"command": "ps aux"}]},
                "tool_use_id": "tu1"
            }
        })
        .to_string();
        let crossing = parse_crossing_detail(&detail).expect("terminal crossing should parse");
        let resume = PermissionResponseResume {
            run_id: "run-1".to_string(),
            session_id: Some("session-1".to_string()),
            issue_id: None,
            predecessor_turn_id: Some("turn-1".to_string()),
            successor: Some(HostWaitSuccessor::Successor {
                turn_id: "turn-2".to_string(),
                inserted: true,
                state: TurnState::Pending,
            }),
            job_id: Some("job-1".to_string()),
            duplicate: false,
            withdrawn_notice: None,
        };

        assert!(!should_resume_permission_response(
            Some(&crossing),
            &resume,
            false
        ));
    }
    #[test]
    fn grant_error_rides_on_the_response_without_rewriting_the_answer() {
        let augmented = with_grant_error(r#"{"behavior":"allow"}"#, "disk full");
        let value: serde_json::Value = serde_json::from_str(&augmented).unwrap();
        // The recorded decision stays truthful; only the failure is added.
        assert_eq!(value["behavior"], "allow");
        assert_eq!(value[GRANT_ERROR_KEY], "disk full");
    }
    #[test]
    fn grant_error_survives_a_response_that_is_not_json() {
        let augmented = with_grant_error("not json at all", "disk full");
        let value: serde_json::Value = serde_json::from_str(&augmented).unwrap();
        assert_eq!(value[GRANT_ERROR_KEY], "disk full");
    }
    /// A lost answer whose notice cannot be queued says so, with the reason,
    /// rather than promising the job was told.
    #[tokio::test]
    async fn a_lost_permission_answer_the_job_cannot_be_told_says_so() {
        let orch = test_orchestrator().await;
        seed_permission_lineage(&orch).await;
        orch.db
            .local
            .execute("DROP TABLE queued_messages", ())
            .await
            .unwrap();
        let reply = tell_job_of_unperformed_answer(&orch, "run-1", "request-1", "notice").await;
        assert!(
            reply.starts_with(
                "The act was not performed, and the job could not be told: queueing the notice failed:"
            ),
            "{reply}"
        );
        let reply = tell_job_of_unperformed_answer(&orch, "run-none", "request-2", "notice").await;
        assert_eq!(
            reply,
            "The act was not performed, and the job could not be told: run run-none has no owning job."
        );
    }
    /// The question form: a lost answer that cannot be queued says so and
    /// carries the answer itself.
    #[tokio::test]
    async fn a_lost_question_answer_the_job_cannot_be_told_carries_the_answer() {
        let orch = test_orchestrator().await;
        seed_permission_lineage(&orch).await;
        orch.db
            .local
            .execute("DROP TABLE queued_messages", ())
            .await
            .unwrap();
        let reply = crate::authorization::prompts::queue_lost_answer(
            &orch,
            &orch.db.local,
            "run-1",
            "prompt-1",
            "Option A",
        )
        .await;
        assert!(
            reply.starts_with("The job could not be told: queueing the answer failed:"),
            "{reply}"
        );
        assert!(reply.ends_with("The answer was: Option A"), "{reply}");
    }
    /// A re-dispatched write that failed reaches the agent as the error its
    /// client would have shown inline, led by the count line; anything else is
    /// handed over unchanged.
    #[test]
    fn a_re_dispatched_write_renders_as_its_inline_reply() {
        let failed = r#"{"applied":[],"failures":[{"index":0,"target":"cairn://p/rs/queue","mode":"patch","kind":"resource","error":"refused"}]}"#;
        let (text, is_error) = re_dispatched_reply("write", failed.to_string());
        assert!(is_error);
        assert!(
            text.starts_with("1 of 1 changes failed: [0] cairn://p/rs/queue patch: refused"),
            "{text}"
        );
        let landed = r#"{"applied":[{"index":0,"target":"cairn://p/rs/queue","mode":"patch","kind":"resource","summary":"moved"}]}"#;
        assert_eq!(
            re_dispatched_reply("write", landed.to_string()),
            (landed.to_string(), false)
        );
        assert_eq!(
            re_dispatched_reply("run", failed.to_string()),
            (failed.to_string(), false)
        );
    }
}
