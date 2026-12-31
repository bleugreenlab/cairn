use crate::models::{TurnStartReason, TurnState, TurnYieldReason};
use crate::orchestrator::Orchestrator;
use crate::runs::durable_suspend;
use crate::runs::host_wait_successor::{
    continue_into_host_wait_successor, ensure_host_wait_successor_conn, ensure_successor_turn,
    run_turn_context, HostWaitAnswer, HostWaitKind, HostWaitSuccessor, SuccessorTurnUpdate,
};
use cairn_common::callback_contract::INLINE_DURABLE_WAIT_BUDGET;
use cairn_common::identity::{AppearanceTransport, PrincipalRef};
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;

use cairn_core_base::handoff::{HandoffClosed, WithdrawalCause};

fn withdrawn_response_json(cause: WithdrawalCause) -> String {
    serde_json::json!({ "withdrawn": { "cause": cause } }).to_string()
}

#[cfg(test)]
mod withdrawal_cause_tests {
    use super::*;

    #[test]
    fn withdrawal_causes_round_trip_including_stored_handoff_values() {
        for (stored, cause) in [
            ("batch_cancelled", WithdrawalCause::BatchCancelled),
            (
                "executor_link_dropped",
                WithdrawalCause::ExecutorLinkDropped,
            ),
            ("batch_settled", WithdrawalCause::BatchSettled),
            ("context_dropped", WithdrawalCause::ContextDropped),
            ("operator_compact", WithdrawalCause::OperatorCompact),
            ("operator_stop", WithdrawalCause::OperatorStop),
            ("provider_change", WithdrawalCause::ProviderChange),
            ("superseded", WithdrawalCause::Superseded),
            ("retracted", WithdrawalCause::Retracted),
            ("inline_deadline", WithdrawalCause::InlineDeadline),
        ] {
            let row = format!(r#"{{"withdrawn":{{"cause":"{stored}"}}}}"#);
            assert_eq!(withdrawn_cause(Some(&row)), Some(cause));
            assert_eq!(
                withdrawn_cause(Some(&withdrawn_response_json(cause))),
                Some(cause)
            );
        }
    }
}

pub fn withdrawn_cause(response: Option<&str>) -> Option<WithdrawalCause> {
    let value = serde_json::from_str::<serde_json::Value>(response?).ok()?;
    serde_json::from_value(value.get("withdrawn")?.get("cause")?.clone()).ok()
}

pub fn withdrawn_notice(cause: Option<WithdrawalCause>) -> String {
    let cause = cause
        .map(WithdrawalCause::sentence)
        .unwrap_or("its recorded cause could not be read");
    format!(
        "This permission was withdrawn before it was answered: {cause}. Your answer was not \
         recorded, nothing was replayed, and no turn was started."
    )
}

fn withdrawn_continuation_notice(cause: WithdrawalCause) -> String {
    format!(
        "The permission you were waiting on was withdrawn before it was answered: {}. No \
         decision was recorded and nothing was granted; retry the call if you still need it.",
        cause.sentence()
    )
}

#[doc(hidden)]
pub enum Handoff {
    Unwatched,
    Watched(tokio::sync::watch::Receiver<Option<HandoffClosed>>),
}

impl Handoff {
    // WHY: an older executor abandons a relayed fence callback at a flat 30 s even while its
    // batch keeps running, so a watched wait answers inside `RELAYED_FENCE_WAIT_BUDGET`.
    pub(crate) fn budget(&self) -> std::time::Duration {
        match self {
            Self::Unwatched => INLINE_DURABLE_WAIT_BUDGET,
            Self::Watched(_) => cairn_common::callback_contract::RELAYED_FENCE_WAIT_BUDGET,
        }
    }

    pub(crate) fn observed(&self) -> Option<HandoffClosed> {
        match self {
            Self::Unwatched => None,
            Self::Watched(rx) => *rx.borrow(),
        }
    }

    pub(crate) async fn closed(&mut self) -> HandoffClosed {
        let Self::Watched(rx) = self else {
            return std::future::pending().await;
        };
        loop {
            if let Some(cause) = *rx.borrow_and_update() {
                return cause;
            }
            if rx.changed().await.is_err() {
                return rx.borrow().unwrap_or(HandoffClosed::ContextDropped);
            }
        }
    }
}

pub(crate) async fn stop_batch_permissions_conn(
    conn: &cairn_db::storage::TrackedConnection,
    run_id: &str,
    now: i64,
    cause: WithdrawalCause,
) -> DbResult<()> {
    let response = withdrawn_response_json(cause);
    let mut requests = conn
        .query(
            concat!(
                "UPDATE permission_requests AS pr
             SET status = 'withdrawn', response = ?2, responded_at = ?3
             WHERE pr.run_id = ?1 AND pr.status = 'pending' AND ",
                cairn_db::batch_fence_permission_sql!(),
                " RETURNING id"
            ),
            params![run_id, response, now],
        )
        .await?;
    let mut ids = Vec::new();
    while let Some(row) = requests.next().await? {
        ids.push(row.text(0)?);
    }
    drop(requests);
    for id in ids {
        let _ = cairn_db::stored_status::notifications::permission_closed(conn, &id, now).await?;
    }

    // WHY: an answer may already have won the card's CAS without driving its turn, so stop
    // and record this terminal disposition before the park can release that driver. It ends
    // `user_stop` whatever the cause, as `kill_cut_off_reason` records: a provider change is
    // the operator's edit. Never cancel a newer or running successor here.
    let mut successors = conn
        .query(
            concat!(
                "UPDATE turns AS t SET state = 'cancelled', end_reason = 'user_stop',
                ended_at = ?2, updated_at = ?2
             WHERE t.state = 'pending' AND t.run_id IS NULL AND EXISTS (
                SELECT 1 FROM permission_requests pr WHERE pr.run_id = ?1 AND ",
                cairn_db::batch_permission_owns_successor_sql!(),
                "
             )
             RETURNING id"
            ),
            params![run_id, now],
        )
        .await?;
    let mut turns = Vec::new();
    while let Some(row) = successors.next().await? {
        turns.push(row.text(0)?);
    }
    drop(successors);
    for id in turns {
        use cairn_db::stored_status::{jobs, notifications};
        let _ = notifications::turn_state_written(conn, &id, notifications::FailureOwner::Operator)
            .await?;
        let _ = jobs::set_head_turn_at(conn, &id, jobs::HeadTurn::Idle, now).await?;
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq)]
#[doc(hidden)]
pub enum Withdrawal {
    NotPending,
    Withdrawn {
        restored_outer_wait: bool,
        hand_back: HandBack,
    },
}

#[derive(Debug, Clone, PartialEq)]
#[doc(hidden)]
pub enum HandBack {
    NoTurn,
    HeldByAnotherWait,
    Unyielded,
    ProviderTurnEnded {
        job_id: Option<String>,
        successor: HostWaitSuccessor,
    },
    Settled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum HandBackPolicy {
    Resume,
    // WHY: an operator Compact withdraws every ask of a session it is about to kill and
    // settles the turn itself; un-yielding would restart work in the session being torn down.
    None,
}

#[doc(hidden)]
pub async fn withdraw_permission_request(
    orch: &Orchestrator,
    run_id: &str,
    request_id: &str,
    tool_use_id: &str,
    predecessor_turn_id: Option<&str>,
    cause: WithdrawalCause,
    policy: HandBackPolicy,
) -> DbResult<Withdrawal> {
    use crate::agent_process::process::RunOccupancy;

    // WHY: process occupancy is the only witness to whether the provider turn is still open;
    // it decides between un-yielding and deferring to a successor owner, never both.
    let provider_turn_open = policy == HandBackPolicy::Resume
        && predecessor_turn_id.is_some_and(|turn| match orch.process_state.get_occupancy(run_id) {
            Some(RunOccupancy::AwaitingHost { turn_id }) => turn_id == turn,
            Some(RunOccupancy::ServingTurn(turn_id)) => turn_id == turn,
            _ => false,
        });
    let response = withdrawn_response_json(cause);
    let now = chrono::Utc::now().timestamp() as i32;
    let withdrawal = orch
        .db
        .local
        .write(|conn| {
            let (run_id, request_id, tool_use_id, response) = (
                run_id.to_string(),
                request_id.to_string(),
                tool_use_id.to_string(),
                response.clone(),
            );
            let predecessor = predecessor_turn_id.map(str::to_string);
            Box::pin(async move {
                let changed = conn
                    .execute(
                        "UPDATE permission_requests \
                         SET status = 'withdrawn', response = ?2, responded_at = ?3 \
                         WHERE id = ?1 AND status = 'pending'",
                        params![request_id.as_str(), response.as_str(), now],
                    )
                    .await?;
                if changed == 0 {
                    return Ok(Withdrawal::NotPending);
                }
                let _ = cairn_db::stored_status::notifications::permission_closed(
                    conn,
                    &request_id,
                    i64::from(now),
                )
                .await?;
                let inherited = match predecessor.as_deref() {
                    Some(turn_id) => {
                        durable_suspend::inherits_batch_permission_transfer(
                            conn,
                            &run_id,
                            &tool_use_id,
                            turn_id,
                        )
                        .await?
                    }
                    None => false,
                };
                let restored_outer_wait = if policy == HandBackPolicy::Resume && !inherited {
                    durable_suspend::reclaim_from_inner_wait(conn, &run_id, &tool_use_id).await?
                } else {
                    false
                };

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
                if let Some(job_id) = job_id.as_deref() {
                    let issue_id = issue_id_for_run_conn(conn, &run_id).await?;
                    if let Err(e) = crate::transitions::outcome::recompute_job_owner_attention_conn(
                        conn,
                        job_id,
                        issue_id.as_deref(),
                    )
                    .await
                    {
                        log::warn!("Failed to recompute owner attention for {job_id}: {e}");
                    }
                }

                let hand_back = match predecessor.as_deref() {
                    None => HandBack::NoTurn,
                    Some(_) if policy == HandBackPolicy::None => HandBack::Settled,
                    Some(turn_id) => {
                        if (!provider_turn_open && restored_outer_wait)
                            || turn_held_by_another_wait(conn, turn_id, &request_id).await?
                        {
                            HandBack::HeldByAnotherWait
                        } else if provider_turn_open {
                            conn.execute(
                                "UPDATE turns \
                                 SET state = 'running', yield_reason = NULL, ended_at = NULL, \
                                     updated_at = ?2 \
                                 WHERE id = ?1 AND state = 'yielded'",
                                params![turn_id, now],
                            )
                            .await?;
                            let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                                conn,
                                turn_id,
                                cairn_db::stored_status::jobs::HeadTurn::Running,
                                chrono::Utc::now().timestamp(),
                            )
                            .await?;
                            HandBack::Unyielded
                        } else {
                            HandBack::ProviderTurnEnded {
                                job_id: job_id.clone(),
                                successor: ensure_host_wait_successor_conn(
                                    conn,
                                    &run_id,
                                    turn_id,
                                    HostWaitKind::Permission,
                                )
                                .await?,
                            }
                        }
                    }
                };
                Ok(Withdrawal::Withdrawn {
                    restored_outer_wait,
                    hand_back,
                })
            })
        })
        .await?;

    let Withdrawal::Withdrawn { hand_back, .. } = &withdrawal else {
        return Ok(withdrawal);
    };
    log::info!(
        "withdrew permission {request_id} for run {run_id}: {} (hand-back: {hand_back:?})",
        cause.sentence()
    );
    let emitter = &*orch.services.emitter;
    let change =
        crate::notify::permission_request_db_change_for_id(&orch.db.local, request_id, "update")
            .await;
    let _ = emitter.emit("db-change", change);
    if let Some(turn_id) = predecessor_turn_id {
        if let HandBack::ProviderTurnEnded {
            job_id: Some(job_id),
            successor,
        } = hand_back
        {
            if super::permission::continue_withdrawn_batch(
                orch,
                run_id,
                request_id,
                turn_id,
                job_id,
                successor,
                withdrawn_continuation_notice(cause),
            )
            .await?
            {
                return Ok(withdrawal);
            }
        }
        match hand_back {
            HandBack::Unyielded => {
                orch.process_state.begin_turn(run_id, turn_id);
                let change =
                    crate::notify::turn_db_change_for_id(&orch.db.local, turn_id, "update").await;
                let _ = emitter.emit("db-change", change);
            }
            HandBack::ProviderTurnEnded {
                job_id: Some(job_id),
                successor:
                    HostWaitSuccessor::Successor {
                        turn_id: successor_turn_id,
                        state: TurnState::Pending,
                        ..
                    },
            } => {
                if let HostWaitSuccessor::Successor { inserted: true, .. } =
                    hand_back_successor(hand_back)
                {
                    let change = crate::notify::turn_db_change_for_id(
                        &orch.db.local,
                        successor_turn_id,
                        "insert",
                    )
                    .await;
                    let _ = emitter.emit("db-change", change);
                }
                let outcome = continue_into_host_wait_successor(
                    orch,
                    &orch.db.local,
                    &HostWaitAnswer::permission(request_id),
                    job_id,
                    successor_turn_id,
                    &withdrawn_continuation_notice(cause),
                )
                .await;
                log::info!(
                    "withdrawn permission {request_id}: continued turn {turn_id} into \
                     {successor_turn_id}: {outcome:?}"
                );
            }
            HandBack::ProviderTurnEnded { successor, .. } => log::warn!(
                "withdrawn permission {request_id} left turn {turn_id} yielded: its provider \
                 turn has ended and there is no pending successor to continue in ({successor:?})"
            ),
            HandBack::NoTurn | HandBack::HeldByAnotherWait | HandBack::Settled => {}
        }
    }
    Ok(withdrawal)
}

fn hand_back_successor(hand_back: &HandBack) -> &HostWaitSuccessor {
    match hand_back {
        HandBack::ProviderTurnEnded { successor, .. } => successor,
        _ => &HostWaitSuccessor::Unowned,
    }
}

async fn turn_held_by_another_wait(
    conn: &cairn_db::storage::TrackedConnection,
    turn_id: &str,
    request_id: &str,
) -> DbResult<bool> {
    // WHY: a call held open on its socket (`agent_waits.hold`) keeps its turn running, not
    // yielded, so it holds nothing here.
    let mut rows = conn
        .query(
            "SELECT EXISTS(SELECT 1 FROM permission_requests \
                           WHERE turn_id = ?1 AND status = 'pending' AND id <> ?2) \
                 OR EXISTS(SELECT 1 FROM prompts WHERE turn_id = ?1 AND answered_at IS NULL AND withdrawn_at IS NULL \
                                    AND withdrawn_at IS NULL) \
                 OR EXISTS(SELECT 1 FROM agent_waits \
                           WHERE predecessor_turn_id = ?1 AND state IN ('pending', 'resolving') \
                           AND hold IS NULL)",
            params![turn_id, request_id],
        )
        .await?;
    Ok(rows
        .next()
        .await?
        .map(|row| row.i64(0))
        .transpose()?
        .unwrap_or(0)
        != 0)
}

pub(crate) async fn issue_id_for_run(db: &LocalDb, run_id: &str) -> DbResult<Option<String>> {
    let run_id = run_id.to_string();
    db.read(|conn| Box::pin(async move { issue_id_for_run_conn(conn, &run_id).await }))
        .await
}

pub(crate) async fn issue_id_for_run_conn(
    conn: &cairn_db::storage::TrackedConnection,
    run_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT issue_id FROM runs WHERE id = ?1 LIMIT 1",
            params![run_id],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| row.opt_text(0))
        .transpose()
        .map(|value| value.flatten())
}

pub async fn recompute_issue_status_for_issue(db: &LocalDb, issue_id: &str) -> DbResult<()> {
    let issue_id = issue_id.to_string();
    db.write(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move {
            crate::transitions::outcome::recompute_issue_status_conn(conn, &issue_id).await?;
            Ok(())
        })
    })
    .await
}

pub(crate) async fn yield_turn_for_host(
    conn: &cairn_db::storage::TrackedConnection,
    turn_id: &str,
    reason: TurnYieldReason,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT state FROM turns WHERE id = ?1 LIMIT 1",
            params![turn_id],
        )
        .await?;
    let current = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Row(format!("turn not found: {}", turn_id)))?
        .text(0)?;
    let state: TurnState = current.parse().map_err(DbError::Row)?;
    if state != TurnState::Running {
        return Ok(false);
    }

    let now = chrono::Utc::now().timestamp() as i32;
    let reason = reason.to_string();
    conn.execute(
        "
        UPDATE turns
        SET state = 'yielded',
            yield_reason = ?1,
            ended_at = ?2,
            updated_at = ?2
        WHERE id = ?3
        ",
        params![reason.as_str(), now, turn_id],
    )
    .await?;
    let _ = cairn_db::stored_status::jobs::set_head_turn_at(
        conn,
        turn_id,
        cairn_db::stored_status::jobs::HeadTurn::Idle,
        i64::from(now),
    )
    .await?;
    // WHY: a parked turn may free its execution's fleet slot.
    conn.on_commit(cairn_db::admission_hint::evidence_changed);
    Ok(true)
}

pub enum WaitSuccessor {
    Ready(SuccessorTurnUpdate),
    Collision {
        turn_id: String,
        start_reason: String,
        state: TurnState,
    },
}

pub async fn ensure_wait_resolved_successor(
    db: &LocalDb,
    run_id: &str,
    predecessor_turn_id: &str,
) -> DbResult<Option<WaitSuccessor>> {
    let run_id = run_id.to_string();
    let predecessor_turn_id = predecessor_turn_id.to_string();
    db.write(|conn| {
        let run_id = run_id.clone();
        let predecessor_turn_id = predecessor_turn_id.clone();
        Box::pin(async move {
            let Some((job_id, session_id)) = run_turn_context(conn, &run_id).await? else {
                return Ok(None);
            };
            let existing = {
                let mut rows = conn
                    .query(
                        "SELECT id, start_reason, state FROM turns WHERE predecessor_id = ?1 ORDER BY sequence ASC LIMIT 1",
                        params![predecessor_turn_id.clone()],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Some((row.text(0)?, row.text(1)?, row.text(2)?)),
                    None => None,
                }
            };
            // WHY: a racing continuation such as a user steer may already be the predecessor's
            // successor; matching `start_reason` keeps the wait from adopting a foreign turn.
            if let Some((turn_id, start_reason, state)) = existing {
                if start_reason == TurnStartReason::WaitResolved.to_string() {
                    return Ok(Some(WaitSuccessor::Ready(SuccessorTurnUpdate {
                        turn_id,
                        inserted: false,
                        started: false,
                    })));
                }
                let state: TurnState = state.parse().map_err(DbError::Row)?;
                return Ok(Some(WaitSuccessor::Collision {
                    turn_id,
                    start_reason,
                    state,
                }));
            }
            let update = ensure_successor_turn(
                conn,
                &session_id,
                &job_id,
                &predecessor_turn_id,
                TurnStartReason::WaitResolved,
            )
            .await?;
            Ok(Some(WaitSuccessor::Ready(update)))
        })
    })
    .await
}

#[doc(hidden)]
pub fn answerer_label(
    transport: AppearanceTransport,
    actor: Option<&str>,
    provider: Option<&str>,
) -> String {
    match transport {
        AppearanceTransport::AuthenticatedOperator
        | AppearanceTransport::AuthenticatedDesktop
        | AppearanceTransport::CompanionApp => "the operator".to_string(),
        // WHY: rows stored before the principal was recorded hold the node URI as plain text.
        AppearanceTransport::ResourcePatch => match actor {
            None => "an agent".to_string(),
            Some(actor) => match serde_json::from_str::<PrincipalRef>(actor) {
                Ok(PrincipalRef::Agent { node, .. }) => node,
                Ok(_) => "an agent".to_string(),
                Err(_) => actor.to_string(),
            },
        },
        AppearanceTransport::ChannelReply => provider.map_or_else(
            || "a channel reply".to_string(),
            |provider| format!("a reply on {provider}"),
        ),
        AppearanceTransport::RemoteIntent => "another Cairn client".to_string(),
        AppearanceTransport::NonOperatorInvoke => {
            "a signed-in user without operator rights".to_string()
        }
        AppearanceTransport::LocalInvoke => "an unverified local caller".to_string(),
        AppearanceTransport::RemoteClient => "operator via an enrolled device".to_string(),
        AppearanceTransport::Ingress
        | AppearanceTransport::ServedApi
        | AppearanceTransport::StandingServiceRelay
        | AppearanceTransport::HostRoot => "an unrecognized answerer".to_string(),
    }
}
