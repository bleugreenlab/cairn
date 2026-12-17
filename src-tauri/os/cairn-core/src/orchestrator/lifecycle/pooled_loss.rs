//! Sessions whose pooled Codex server was lost (cairn/9382).
//!
//! A shared app-server's loss is reported once by the pool, with every bound
//! attachment it held ([`crate::backends::codex::pool::ServerLoss`]). Calls
//! on it fail closed where the pool host hears of it. Sessions are recovered
//! here in two phases, so nothing about one session waits on another's
//! resume:
//!
//! 1. For every session, under its job's launch lock: a session the run no
//!    longer holds is left alone (the loss is stale for it). Otherwise a turn
//!    in flight is never reported as finished: its open tool calls are
//!    answered as lost with the process, and it ends `codex_server_lost`, or
//!    `codex_server_lost_tool_outstanding` when a call was outstanding, a
//!    durable hold that the continuation funnel enforces until an explicit
//!    Continue. The run's registration is fenced, so nothing the lost
//!    server's reader still holds (a buffered goal turn start included) can
//!    admit work. A held job's filer is told at once.
//! 2. Each session is resumed on the successor concurrently, its native goal
//!    paused before the resume, so nothing continues by itself; the pool
//!    allows one resume per server at a time. Every attempt is bounded by
//!    [`RECOVERY_DEADLINE`] from the loss, independently of any request or
//!    acquisition blocked under it: at the deadline its owner abandons it, and
//!    a result that arrives later installs nothing. An idle session ends
//!    there; an interrupted turn without an outstanding call gets the one
//!    automatic successor through the ordinary continuation funnel and its
//!    admission, with the goal left as it stands. A resume that fails or runs
//!    out of time ends the run `codex_pooled_resume_failed`; its turn, if it
//!    had one, is held the same way, and its filer is told.
//!
//! A job left resting on an interrupted turn is never left quietly: the one
//! party its shape names (its spawner, its parent's watchers, or the operator)
//! is told it waits for Continue, whether a call was outstanding, the resume
//! failed, or the automatic successor was refused. An idle session lost
//! nothing, and its next message starts it again.

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::backends::codex::pool::{LostAttachment, ServerLossCause};
use crate::backends::codex::{AttemptGate, Reattached};
use crate::models::TurnEndReason;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{run_db_blocking, RowExt};

use super::common::{job_id_for_run, settle_turn_interruption, FailureOwner};
use super::unanswered_calls::{open_call_names, settle_unanswered_calls, InterruptCause};

/// How long a lost server's sessions have, from the loss being handled, to
/// be resumed on a successor.
pub(crate) const RECOVERY_DEADLINE: Duration = Duration::from_secs(60);

/// The exit reason an open tool call is answered with when its pooled server
/// was lost.
pub(crate) const CODEX_SERVER_LOST_REASON: &str = "codex_server_lost";

const TOOL_OUTSTANDING_NOTICE: &str = "a tool call was in flight when its shared Codex server was lost, so whether it took effect is unknown. It waits for Continue; check what the call touched first.";

/// What the loss interrupted on one session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Interrupted {
    Idle,
    Turn {
        turn_id: String,
        tool_outstanding: bool,
    },
}

/// What recovery did for one session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SessionRecovery {
    /// The run no longer held the lost attachment.
    Stale,
    /// Resumed on the successor; `continued` says whether the one automatic
    /// successor turn was launched.
    Resumed {
        interrupted: Interrupted,
        continued: bool,
    },
    /// Could not be resumed; the run ended `codex_pooled_resume_failed`.
    Failed { reason: String },
}

/// What phase one settled for a session still held by its run.
#[derive(Debug, Clone)]
pub(crate) struct Settled {
    run_id: String,
    job_id: Option<String>,
    interrupted: Interrupted,
}

/// Recover every session a lost server held: all interruptions and holds
/// recorded first, then every resume concurrently, all within one
/// [`RECOVERY_DEADLINE`] from now.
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

/// Both phases for one session, with `attempt` as its resume.
#[cfg(test)]
pub(crate) fn recover_session_with(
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

/// Phase one: under the job's launch lock, check the run still holds the
/// lost attachment, settle what the loss cut off, fence the registration, and
/// tell a held job's filer.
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

/// Phase two: run `attempt` on a thread of its own and wait for it until
/// `deadline`, then act on what it came to.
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
        // It committed just as the deadline passed: the move stands, and its
        // answer follows.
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
            // The run ends `codex_pooled_resume_failed`, which the
            // continuation funnel holds for an explicit Continue.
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

/// Settle what the loss cut off on `run_id`, under its job's launch lock: a
/// tracked turn ends `codex_server_lost` (held as
/// `codex_server_lost_tool_outstanding` when a call was outstanding) with its
/// open calls answered as lost, and the run's occupancy returns to idle.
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
    // A turn whose calls cannot be read is held, never continued blind.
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

/// What became of the one automatic successor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Successor {
    Launched,
    /// The job moved on (a Stop, an explicit Continue, a relaunch) after the
    /// resume: the interrupted turn is no longer its head, or the run no
    /// longer holds the resumed attachment. Nothing is owed for the old turn.
    StoodDown,
    /// The continuation funnel refused it; the job waits for Continue.
    Refused,
}

/// The one automatic successor for `turn_id`, through the continuation
/// funnel's recovery entry and its admission, with the goal left as it
/// stands. It is reserved under the job's launch lock against the exact
/// interrupted head and the exact resumed attachment, so a delayed recovery
/// can never continue a head or attachment that replaced them.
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

/// End a session that could not be resumed, visibly and without anything to
/// relaunch it, if the run still holds the lost attachment.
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

/// Tell the one party `job_id`'s shape names that it rests on `turn_id`,
/// interrupted, and waits for Continue.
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
