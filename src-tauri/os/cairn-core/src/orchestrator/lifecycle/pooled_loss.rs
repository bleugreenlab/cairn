use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::backends::codex::pool::{LostAttachment, ServerLossCause};
use crate::backends::codex::{AttemptGate, Reattached};
use crate::models::TurnEndReason;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{run_db_blocking, RowExt};

use super::common::{job_id_for_run, settle_turn_interruption, FailureOwner};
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
    Failed {
        reason: String,
    },
}

#[derive(Debug, Clone)]
pub(crate) struct Settled {
    run_id: String,
    job_id: Option<String>,
    interrupted: Interrupted,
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
    attempt: impl FnOnce(&AttemptGate) -> Result<Reattached, String> + Send + 'static,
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
    let interrupted = {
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
        let interrupted = settle_interrupted_turn(orch, &run_id);
        orch.process_state
            .fence_pooled_registration(&run_id, &lost.identity);
        interrupted
    };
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
    })
}

fn resume_settled(
    orch: &Orchestrator,
    cause: ServerLossCause,
    lost: &LostAttachment,
    settled: Settled,
    deadline: Instant,
    attempt: impl FnOnce(&AttemptGate) -> Result<Reattached, String> + Send + 'static,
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
            Err(format!("no resume within {}s", RECOVERY_DEADLINE.as_secs()))
        }
        Err(_) => answered
            .recv()
            .unwrap_or_else(|_| Err("the resume ended without an answer".to_string())),
    };
    let Settled {
        run_id,
        job_id,
        interrupted,
    } = settled;
    match outcome {
        Ok(Reattached::Superseded) => SessionRecovery::Stale,
        Ok(Reattached::Resumed { attachment, .. }) => {
            let continued = match (&interrupted, job_id.as_deref()) {
                (
                    Interrupted::Turn {
                        turn_id,
                        tool_outstanding: false,
                    },
                    Some(job_id),
                ) => match continue_once(orch, job_id, &run_id, turn_id, &attachment) {
                    Successor::Launched => true,
                    Successor::StoodDown => false,
                    Successor::Refused => {
                        tell_waiting(
                            orch,
                            job_id,
                            turn_id,
                            "its shared Codex server was lost mid-turn; its session was resumed, but the automatic continuation was refused, so it waits for Continue.",
                        );
                        false
                    }
                },
                (Interrupted::Idle, Some(_)) => {
                    if let Err(error) =
                        crate::messages::delivery::flush_pending_directs_on_idle(orch, &run_id)
                    {
                        log::warn!(
                            "could not deliver what waited for run {run_id} while its pooled server was lost: {error}"
                        );
                    }
                    false
                }
                _ => false,
            };
            SessionRecovery::Resumed {
                interrupted,
                continued,
            }
        }
        Err(error) => {
            let reason = format!(
                "Its shared Codex server was lost ({}) and the session could not be resumed on a successor: {error}. Continue it to start again.",
                cause.as_str()
            );
            fail_unresumed(orch, &run_id, lost, &reason);
            if let (Interrupted::Turn { turn_id, .. }, Some(job_id)) =
                (&interrupted, job_id.as_deref())
            {
                tell_waiting(orch, job_id, turn_id, &reason);
            }
            SessionRecovery::Failed { reason }
        }
    }
}

fn settle_interrupted_turn(orch: &Orchestrator, run_id: &str) -> Interrupted {
    if orch
        .process_state
        .get_occupancy(run_id)
        .is_none_or(|occupancy| {
            matches!(occupancy, crate::agent_process::process::RunOccupancy::Idle)
        })
    {
        return Interrupted::Idle;
    }
    let Some(turn_id) = orch.process_state.get_current_turn_id(run_id) else {
        return Interrupted::Idle;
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
    match settle_turn_interruption(orch, &turn_id, Some(reason), FailureOwner::Operator) {
        Ok(change) => {
            let _ = orch.services.emitter.emit("db-change", change);
        }
        Err(error) => log::error!(
            "could not settle turn {turn_id} interrupted by run {run_id}'s lost pooled server: {error}"
        ),
    }
    if let Some(owner) = owner {
        orch.process_state.transition_to_warm_if_owned(&owner);
    }
    Interrupted::Turn {
        turn_id,
        tool_outstanding,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Successor {
    Launched,
    StoodDown,
    Refused,
}

fn continue_once(
    orch: &Orchestrator,
    job_id: &str,
    run_id: &str,
    turn_id: &str,
    attachment: &crate::backends::codex::pool::AttachmentIdentity,
) -> Successor {
    let launch_lock = orch.job_launch_lock(job_id);
    let guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let head = run_db_blocking({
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
    });
    let holds = orch
        .process_state
        .pooled_attachment(run_id)
        .is_some_and(|current| current.identity() == attachment);
    let head_is_turn = head
        .as_ref()
        .ok()
        .and_then(|head| head.as_deref())
        .is_some_and(|head| head == turn_id);
    if !head_is_turn || !holds {
        return Successor::StoodDown;
    }
    match crate::execution::jobs::continue_job_launch_locked_for_recovery(
        orch,
        job_id,
        Some(crate::execution::jobs::ResumeContext {
            suppress_user_event: true,
            leave_goal_untouched: true,
            ..Default::default()
        }),
        guard,
    ) {
        Ok(_) => Successor::Launched,
        Err(error) => {
            log::warn!(
                "job {job_id}'s automatic continuation after its pooled server was lost was refused: {error}"
            );
            Successor::Refused
        }
    }
}

fn fail_unresumed(orch: &Orchestrator, run_id: &str, lost: &LostAttachment, reason: &str) {
    let holds = orch
        .process_state
        .pooled_attachment(run_id)
        .is_some_and(|current| current.identity() == &lost.identity);
    if !holds {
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
