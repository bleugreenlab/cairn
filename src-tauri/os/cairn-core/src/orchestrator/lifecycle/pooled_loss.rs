use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::backends::codex::pool::{LostAttachment, ServerLossCause};
use crate::backends::codex::{AttemptGate, Reattached};
use crate::credentials::LoginError;
use crate::models::TurnEndReason;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{run_db_blocking, LocalDb, RowExt};
use cairn_workflow_core::turn::Settle;

use super::common::{job_id_for_run, settle_turn_interruption_conn, FailureOwner};
use super::unanswered_calls::{open_call_names, settle_unanswered_calls, InterruptCause};

pub(crate) const RECOVERY_DEADLINE: Duration = Duration::from_secs(60);

pub(crate) const CODEX_SERVER_LOST_REASON: &str = "codex_server_lost";

const TOOL_OUTSTANDING_NOTICE: &str = "a tool call was in flight when its shared Codex server was lost, so whether it took effect is unknown. It waits for Continue; check what the call touched first.";

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum Interrupted {
    Idle,
    Turn {
        turn_id: String,
        tool_outstanding: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum SessionRecovery {
    Stale,
    Resumed {
        interrupted: Interrupted,
        continued: bool,
    },
    Deferred {
        interrupted: Interrupted,
    },
    Failed {
        reason: String,
    },
}

#[derive(Debug, Clone)]
pub(crate) struct Settled {
    run_id: String,
    job_id: Option<String>,
    interrupted: Interrupted,
    hold: Option<String>,
}

fn reach(_orch: &Orchestrator, _step: &'static str) {
    #[cfg(any(test, feature = "test-utils"))]
    super::watchdog_recovery::test_hooks::reach(
        &_orch.db.local,
        super::watchdog_recovery::test_hooks::Seam::PooledLoss(_step),
    );
}

pub fn recover_pooled_sessions(
    orch: &Orchestrator,
    cause: ServerLossCause,
    lost: Vec<LostAttachment>,
) {
    let deadline = Instant::now() + RECOVERY_DEADLINE;
    let settled: Vec<(LostAttachment, Settled)> = lost
        .into_iter()
        .filter_map(|session| settle_loss(orch, &session).map(|settled| (session, settled)))
        .collect();
    let resumes: Vec<_> = settled
        .into_iter()
        .map(|(session, settled)| {
            let orch = orch.clone();
            std::thread::spawn(move || {
                let outcome = resume_settled(&orch, cause, &session, settled, deadline, {
                    let orch = orch.clone();
                    let session = session.clone();
                    move |gate: &AttemptGate| {
                        crate::backends::codex::reattach_pooled_session(
                            &orch, &session, deadline, gate,
                        )
                    }
                });
                log::info!(
                    "codex pool: session thread {} on lost server {} ({}): {outcome:?}",
                    session.identity.thread_id,
                    session.identity.server_id,
                    cause.as_str()
                );
            })
        })
        .collect();
    for resume in resumes {
        let _ = resume.join();
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn recover_session_with(
    orch: &Orchestrator,
    cause: ServerLossCause,
    lost: &LostAttachment,
    deadline: Instant,
    attempt: impl FnOnce(&AttemptGate) -> Result<Reattached, LoginError> + Send + 'static,
) -> SessionRecovery {
    match settle_loss(orch, lost) {
        Some(settled) => resume_settled(orch, cause, lost, settled, deadline, attempt),
        None => SessionRecovery::Stale,
    }
}

fn settle_loss(orch: &Orchestrator, lost: &LostAttachment) -> Option<Settled> {
    let run_id = lost.identity.run_id.clone()?;
    let job_id = job_id_for_run(orch, &run_id);
    let launch_lock = job_id.as_deref().map(|job| orch.job_launch_lock(job));
    let (interrupted, hold) = {
        let _guard = launch_lock
            .as_ref()
            .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
        let holds = orch
            .process_state
            .pooled_attachment(&run_id)
            .is_some_and(|current| current.identity() == &lost.identity);
        if !holds {
            return None;
        }
        let settled = settle_interrupted_turn(orch, &run_id, job_id.as_deref());
        orch.process_state
            .fence_pooled_registration(&run_id, &lost.identity);
        settled
    };
    reach(orch, "settled");
    if let (Interrupted::Turn { .. }, Some(job_id)) = (&interrupted, job_id.as_deref()) {
        if let Err(error) = crate::execution::advancement::recompute_job(orch, job_id) {
            log::warn!(
                "failed to recompute job {job_id} after its pooled server was lost: {error}"
            );
        }
    }
    if let (
        Interrupted::Turn {
            turn_id,
            tool_outstanding: true,
        },
        Some(job_id),
    ) = (&interrupted, job_id.as_deref())
    {
        tell_waiting(orch, job_id, turn_id, TOOL_OUTSTANDING_NOTICE);
    }
    Some(Settled {
        run_id,
        job_id,
        interrupted,
        hold,
    })
}

fn resume_settled(
    orch: &Orchestrator,
    cause: ServerLossCause,
    lost: &LostAttachment,
    settled: Settled,
    deadline: Instant,
    attempt: impl FnOnce(&AttemptGate) -> Result<Reattached, LoginError> + Send + 'static,
) -> SessionRecovery {
    let gate = Arc::new(AttemptGate::default());
    let (answer, answered) = crossbeam_channel::bounded(1);
    {
        let gate = gate.clone();
        std::thread::spawn(move || {
            let _ = answer.send(attempt(&gate));
        });
    }
    let outcome = match answered.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
        Ok(outcome) => outcome,
        Err(_) if gate.abandon() => {
            Err(format!("no resume within {}s", RECOVERY_DEADLINE.as_secs()).into())
        }
        Err(_) => answered
            .recv()
            .unwrap_or_else(|_| Err("the resume ended without an answer".into())),
    };
    let outcome = match outcome {
        Err(LoginError::Unavailable(error)) => match rest_on_sign_ins(orch, lost, &settled) {
            Ok(recovery) => {
                log::warn!(
                    "run {}'s session waits for its sign-in: {error}",
                    settled.run_id
                );
                return recovery;
            }
            Err(unheld) => Err(format!("{error}; its wait could not be recorded: {unheld}")),
        },
        outcome => outcome.map_err(String::from),
    };
    let run_id = settled.run_id.as_str();
    let job_id = settled.job_id.as_deref();
    match outcome {
        Ok(Reattached::Superseded) => SessionRecovery::Stale,
        Ok(Reattached::Resumed { attachment, .. }) => {
            reach(orch, "reattached");
            let successor = continue_once(orch, &settled, Some(&attachment));
            match (&settled.interrupted, job_id) {
                (Interrupted::Turn { turn_id, .. }, Some(job_id))
                    if successor == Successor::Refused =>
                {
                    tell_waiting(
                        orch,
                        job_id,
                        turn_id,
                        "its shared Codex server was lost mid-turn; its session was resumed, but the automatic continuation was refused, so it waits for Continue.",
                    );
                    retire_wait(orch, &settled);
                }
                (Interrupted::Idle, Some(_)) => deliver_waiting(orch, run_id),
                _ => {}
            }
            SessionRecovery::Resumed {
                continued: successor == Successor::Launched,
                interrupted: settled.interrupted,
            }
        }
        Err(error) => {
            let reason = format!(
                "Its shared Codex server was lost ({}) and the session could not be resumed on a successor: {error}. Continue it to start again.",
                cause.as_str()
            );
            fail_unresumed(orch, run_id, lost, &reason);
            reach(orch, "failed");
            match (&settled.interrupted, job_id) {
                (Interrupted::Turn { turn_id, .. }, Some(job_id)) => {
                    tell_waiting(orch, job_id, turn_id, &reason);
                    if retire_wait(orch, &settled) {
                        deliver_waiting(orch, run_id);
                    }
                }
                (Interrupted::Idle, Some(_)) => {
                    continue_once(orch, &settled, None);
                }
                _ => {}
            }
            SessionRecovery::Failed { reason }
        }
    }
}

fn deliver_waiting(orch: &Orchestrator, run_id: &str) {
    if let Err(error) = crate::messages::delivery::flush_pending_directs_on_idle(orch, run_id) {
        log::warn!(
            "could not deliver what waited for run {run_id} while its pooled server was lost: {error}"
        );
    }
}

fn retire_wait(orch: &Orchestrator, settled: &Settled) -> bool {
    let (Some(job_id), Some(hold_id)) = (settled.job_id.as_deref(), settled.hold.as_deref()) else {
        return false;
    };
    let retired = owning_db(orch, job_id).and_then(|db| {
        let hold_id = hold_id.to_string();
        run_db_blocking(move || async move {
            cairn_attention::wakes::provider_limits::give_up_resume_hold(&db, &hold_id).await
        })
    });
    if let Err(error) = retired {
        log::error!("could not retire job {job_id}'s recovery wait {hold_id}: {error}");
        return false;
    }
    true
}

pub(crate) fn tell_unresumed(
    orch: &Orchestrator,
    hold: &cairn_attention::wakes::provider_limits::ProviderLimitHold,
) {
    if let Some(turn_id) = hold.turn_id.as_deref() {
        tell_waiting(
            orch,
            &hold.job_id,
            turn_id,
            "Its shared Codex server was lost and the session could not be resumed on a successor. Continue it to start again.",
        );
    }
}

fn rest_on_sign_ins(
    orch: &Orchestrator,
    lost: &LostAttachment,
    settled: &Settled,
) -> Result<SessionRecovery, String> {
    let run_id = settled.run_id.as_str();
    let job_id = settled
        .job_id
        .as_deref()
        .ok_or_else(|| "the session has no job".to_string())?;
    let launch_lock = orch.job_launch_lock(job_id);
    let guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if !still_lost(orch, run_id, lost) {
        return Ok(SessionRecovery::Stale);
    }
    let hold = match (&settled.hold, &settled.interrupted) {
        (Some(hold), _) => Some(hold.clone()),
        (None, Interrupted::Idle) => hold_queued_delivery(orch, job_id, run_id)?,
        (None, Interrupted::Turn { .. }) => None,
    };
    if let Some(hold) = hold {
        let db = owning_db(orch, job_id)?;
        run_db_blocking(move || async move {
            crate::orchestrator::wakes::rest_recovery_on_sign_ins(&db, &hold).await
        })?;
    }
    drop(guard);
    reach(orch, "resting");
    if let Err(error) = super::kill_session_with_reason(
        orch,
        run_id,
        super::CODEX_POOLED_RESUME_DEFERRED_EXIT_REASON,
        super::TerminalPolicy::Keep,
    ) {
        log::error!("could not end run {run_id} while its session waits: {error}");
    }
    reach(orch, "ended");
    if let Err(error) = crate::execution::advancement::recompute_job(orch, job_id) {
        log::warn!("failed to recompute job {job_id} while its session waits: {error}");
    }
    orch.notifier.emit_change("provider_limit_holds");
    // WHY: sign-ins that became readable while the run still named its lost server released nothing.
    orch.supply_changed().notify_one();
    if settled.interrupted == Interrupted::Idle {
        deliver_waiting(orch, run_id);
    }
    Ok(SessionRecovery::Deferred {
        interrupted: settled.interrupted.clone(),
    })
}

fn owning_db(orch: &Orchestrator, job_id: &str) -> Result<Arc<LocalDb>, String> {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|error| error.to_string())
    })
}

fn held_continuation(context: &crate::execution::jobs::ResumeContext) -> Result<String, String> {
    use crate::execution::jobs::lifecycle::{ContinuationIntent, HeldContinuation};
    serde_json::to_string(&HeldContinuation::capture(
        None,
        Some(context),
        &ContinuationIntent::Normal,
        crate::execution::jobs::WakeCause::System,
    ))
    .map_err(|error| error.to_string())
}

fn hold_queued_delivery(
    orch: &Orchestrator,
    job_id: &str,
    run_id: &str,
) -> Result<Option<String>, String> {
    let db = owning_db(orch, job_id)?;
    if crate::messages::delivery::collect_pending_for_flush(&db, run_id).is_err() {
        return Ok(None);
    }
    let Some(turn_id) = head_turn(orch, job_id)? else {
        return Ok(None);
    };
    let continuation = held_continuation(&delivery_context())?;
    let (job_id, run_id) = (job_id.to_string(), run_id.to_string());
    run_db_blocking(move || async move {
        db.write(|conn| {
            let (job_id, run_id) = (job_id.clone(), run_id.clone());
            let (turn_id, continuation) = (turn_id.clone(), continuation.clone());
            Box::pin(async move {
                crate::orchestrator::wakes::arm_pooled_recovery_conn(
                    conn,
                    &job_id,
                    &run_id,
                    &turn_id,
                    &continuation,
                    chrono::Utc::now().timestamp(),
                )
                .await
            })
        })
        .await
        .map_err(|error| error.to_string())
    })
}

fn settle_lost_turn(
    orch: &Orchestrator,
    run_id: &str,
    turn_id: &str,
    waiting_job: Option<&str>,
    reason: TurnEndReason,
) -> Result<Option<String>, String> {
    let wait = waiting_job
        .map(|job_id| {
            held_continuation(&successor_context()).map(|json| (job_id.to_string(), json))
        })
        .transpose()?;
    let (change, hold) = run_db_blocking({
        let dbs = orch.db.clone();
        let (run_id, turn_id) = (run_id.to_string(), turn_id.to_string());
        let reason = reason.to_string();
        move || async move {
            let db = cairn_core_base::routing::owning_db_for_turn(&dbs, &turn_id)
                .await
                .map_err(|error| error.to_string())?;
            let hold = db
                .write(|conn| {
                    let (run_id, turn_id) = (run_id.clone(), turn_id.clone());
                    let (reason, wait) = (reason.clone(), wait.clone());
                    Box::pin(async move {
                        let settled = settle_turn_interruption_conn(
                            conn,
                            &turn_id,
                            Some(&reason),
                            FailureOwner::Operator,
                        )
                        .await?;
                        match (settled, wait) {
                            (Settle::Apply, Some((job_id, continuation))) => {
                                crate::orchestrator::wakes::arm_pooled_recovery_conn(
                                    conn,
                                    &job_id,
                                    &run_id,
                                    &turn_id,
                                    &continuation,
                                    chrono::Utc::now().timestamp(),
                                )
                                .await
                            }
                            _ => Ok(None),
                        }
                    })
                })
                .await
                .map_err(|error| error.to_string())?;
            let change = crate::notify::turn_db_change_for_id(&db, &turn_id, "update").await;
            Ok::<_, String>((change, hold))
        }
    })?;
    let _ = orch.services.emitter.emit("db-change", change);
    Ok(hold)
}

fn still_lost(orch: &Orchestrator, run_id: &str, lost: &LostAttachment) -> bool {
    orch.process_state
        .pooled_attachment(run_id)
        .is_some_and(|current| current.identity() == &lost.identity)
}

fn head_turn(orch: &Orchestrator, job_id: &str) -> Result<Option<String>, String> {
    run_db_blocking({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        move || async move {
            let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|error| error.to_string())?;
            db.query_opt(
                "SELECT current_turn_id FROM jobs WHERE id = ?1",
                (job_id,),
                |row| row.opt_text(0),
            )
            .await
            .map(Option::flatten)
            .map_err(|error| error.to_string())
        }
    })
}

fn successor_context() -> crate::execution::jobs::ResumeContext {
    crate::execution::jobs::ResumeContext {
        suppress_user_event: true,
        suppress_self_suspend_note: true,
        leave_goal_untouched: true,
        ..Default::default()
    }
}

fn delivery_context() -> crate::execution::jobs::ResumeContext {
    crate::execution::jobs::ResumeContext {
        delivers_queued: true,
        ..Default::default()
    }
}

fn settle_idle(
    orch: &Orchestrator,
    run_id: &str,
    job_id: Option<&str>,
) -> (Interrupted, Option<String>) {
    let hold = job_id.and_then(|job_id| {
        hold_queued_delivery(orch, job_id, run_id).unwrap_or_else(|error| {
            log::error!(
                "could not record what waits for run {run_id} while its pooled server is lost: {error}"
            );
            None
        })
    });
    (Interrupted::Idle, hold)
}

fn settle_interrupted_turn(
    orch: &Orchestrator,
    run_id: &str,
    job_id: Option<&str>,
) -> (Interrupted, Option<String>) {
    if orch
        .process_state
        .get_occupancy(run_id)
        .is_none_or(|occupancy| {
            matches!(occupancy, crate::agent_process::process::RunOccupancy::Idle)
        })
    {
        return settle_idle(orch, run_id, job_id);
    }
    let Some(turn_id) = orch.process_state.get_current_turn_id(run_id) else {
        return settle_idle(orch, run_id, job_id);
    };
    let owner = orch.process_state.capture_turn_owner(run_id, &turn_id);
    let tool_outstanding = run_db_blocking({
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        let turn_id = turn_id.clone();
        move || async move {
            let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|error| error.to_string())?;
            open_call_names(&db, &run_id, &turn_id)
                .await
                .map_err(|error| error.to_string())
        }
    })
    .map_or(true, |open| !open.is_empty());
    if let Err(error) = settle_unanswered_calls(
        orch,
        run_id,
        &turn_id,
        InterruptCause::ProcessLost {
            exit_reason: CODEX_SERVER_LOST_REASON.to_string(),
        },
    ) {
        log::warn!("could not answer the calls lost with run {run_id}'s pooled server: {error}");
    }
    let reason = if tool_outstanding {
        TurnEndReason::CodexServerLostToolOutstanding
    } else {
        TurnEndReason::CodexServerLost
    };
    let waiting_job = job_id.filter(|_| !tool_outstanding);
    let hold = settle_lost_turn(orch, run_id, &turn_id, waiting_job, reason).unwrap_or_else(|error| {
        log::error!(
            "could not settle turn {turn_id} interrupted by run {run_id}'s lost pooled server: {error}"
        );
        None
    });
    if let Some(owner) = owner {
        orch.process_state.transition_to_warm_if_owned(&owner);
    }
    (
        Interrupted::Turn {
            turn_id,
            tool_outstanding,
        },
        hold,
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Successor {
    Launched,
    StoodDown,
    Held,
    Refused,
}

fn continue_once(
    orch: &Orchestrator,
    settled: &Settled,
    attachment: Option<&crate::backends::codex::pool::AttachmentIdentity>,
) -> Successor {
    let (Some(job_id), Some(hold_id)) = (settled.job_id.as_deref(), settled.hold.as_deref()) else {
        return Successor::StoodDown;
    };
    let launch_lock = orch.job_launch_lock(job_id);
    let guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let superseded = attachment.is_some_and(|attachment| {
        orch.process_state
            .pooled_attachment(&settled.run_id)
            .is_none_or(|current| current.identity() != attachment)
    });
    if superseded {
        return Successor::StoodDown;
    }
    let claimed = claim_wait(orch, job_id, hold_id, &settled.interrupted);
    let (db, cause) = match claimed {
        Ok(Some(claimed)) => claimed,
        Ok(None) => return Successor::StoodDown,
        Err(error) => {
            log::error!("could not claim job {job_id}'s recovery wait {hold_id}: {error}");
            return Successor::StoodDown;
        }
    };
    reach(orch, "claimed");
    let context = match settled.interrupted {
        Interrupted::Idle => delivery_context(),
        Interrupted::Turn { .. } => successor_context(),
    };
    let launched = crate::execution::jobs::lifecycle::continue_job_launch_locked_as(
        cause,
        orch,
        job_id,
        Some(crate::execution::jobs::ResumeContext {
            resolving_hold_id: Some(hold_id.to_string()),
            credential_access: Some(crate::credentials::CredentialAccess::NoPrompt),
            ..context
        }),
        guard,
    );
    let Err(error) = launched else {
        return Successor::Launched;
    };
    log::warn!(
        "job {job_id}'s automatic continuation after its pooled server was lost was refused: {error}"
    );
    let resumes_itself = active_wait(&db, job_id).is_ok_and(|hold| {
        hold.is_some_and(|hold| hold.waits_for_sign_ins() || hold.is_queue_held())
    });
    if resumes_itself || settled.interrupted == Interrupted::Idle {
        Successor::Held
    } else {
        Successor::Refused
    }
}

fn active_wait(
    db: &Arc<LocalDb>,
    job_id: &str,
) -> Result<Option<cairn_attention::wakes::provider_limits::ProviderLimitHold>, String> {
    let (db, job_id) = (db.clone(), job_id.to_string());
    run_db_blocking(move || async move {
        cairn_attention::wakes::provider_limits::active_supply_hold(&db, &job_id).await
    })
}

fn claim_wait(
    orch: &Orchestrator,
    job_id: &str,
    hold_id: &str,
    interrupted: &Interrupted,
) -> Result<Option<(Arc<LocalDb>, crate::execution::jobs::WakeCause)>, String> {
    use crate::messages::delivery::HeldDelivery;
    let db = owning_db(orch, job_id)?;
    let Some(hold) = active_wait(&db, job_id)?
        .filter(|hold| hold.id == hold_id && hold.recovers_pooled_session())
    else {
        return Ok(None);
    };
    let cause = match interrupted {
        Interrupted::Turn { .. } => crate::execution::jobs::WakeCause::System,
        Interrupted::Idle => match crate::messages::delivery::held_delivery(&db, job_id) {
            HeldDelivery::Ready(cause) => cause,
            HeldDelivery::Nothing => {
                run_db_blocking(move || async move {
                    cairn_attention::wakes::provider_limits::give_up_resume_hold(&db, &hold.id)
                        .await
                })?;
                return Ok(None);
            }
            HeldDelivery::Unreadable(error) => return Err(error),
        },
    };
    let claimed = run_db_blocking({
        let db = db.clone();
        move || async move {
            cairn_attention::wakes::provider_limits::claim_supply_hold(
                &db,
                Arc::new(crate::attention_host::CoreRecipients),
                &hold,
                chrono::Utc::now().timestamp(),
            )
            .await
        }
    })?;
    Ok(claimed.then_some((db, cause)))
}

fn fail_unresumed(orch: &Orchestrator, run_id: &str, lost: &LostAttachment, reason: &str) {
    if !still_lost(orch, run_id, lost) {
        return;
    }
    super::record_run_cause_if_active(orch, run_id, reason);
    if let Err(error) = super::kill_session_with_reason(
        orch,
        run_id,
        super::CODEX_POOLED_RESUME_FAILED_EXIT_REASON,
        super::TerminalPolicy::Keep,
    ) {
        log::error!("could not end unresumable pooled run {run_id}: {error}");
    }
}

fn tell_waiting(orch: &Orchestrator, job_id: &str, turn_id: &str, reason: &str) {
    if !super::tell_cut_resume_given_up(
        orch,
        job_id,
        turn_id,
        turn_id,
        reason,
        chrono::Utc::now().timestamp(),
    ) {
        log::warn!("could not tell anyone that job {job_id} waits for Continue after its pooled server was lost");
    }
}
