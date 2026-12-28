use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::agent_process::process::{ProcessIdentity, ProcessTurnOwner};
use crate::orchestrator::attention_push::{push, Boundary, Wake};
use crate::orchestrator::session::insert_error_event;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{run_db_blocking, LocalDb, RowExt};
use cairn_session::agent_process::attach_requests::AttachAnswer;
use cairn_session::runs::watchdog_ledger::CODEX_RETRY_WAIT_SECS;

#[doc(hidden)]
pub const UNATTACHED_GRACE_SECS: i64 = 60;

const CODEX_ANSWER_WAIT: Duration = Duration::from_secs(10);

const ATTACH_ANSWER_WAIT: Duration = Duration::from_secs(2);

// WHY: the longest the watchdog itself lets Codex stay silent, which it allows after an announced retry.
#[doc(hidden)]
pub const STALLED_AFTER: Duration = Duration::from_secs(CODEX_RETRY_WAIT_SECS);

struct UnattachedTurn {
    turn_id: String,
    run_id: String,
    session_id: String,
    job_id: String,
}

const CANDIDATE_SQL: &str = "SELECT t.id, t.run_id, t.session_id, t.job_id
       FROM turns t
       JOIN runs r ON r.id = t.run_id AND r.status = 'live'
       JOIN sessions s ON s.id = t.session_id AND s.backend = 'codex'
       JOIN jobs j ON j.id = t.job_id AND j.current_turn_id = t.id
      WHERE t.state = 'running'
        AND t.started_at <= ?1
        AND (?2 = '' OR t.id = ?2)
        AND NOT EXISTS (
          SELECT 1 FROM codex_watchdog_leases w
           WHERE w.run_id = t.run_id
             AND (w.state IN ('active', 'expired', 'recovery_claimed')
                  OR w.armed_at >= t.started_at)
        )
        AND NOT EXISTS (
          SELECT 1 FROM agent_waits a
           WHERE a.job_id = t.job_id AND a.state IN ('pending', 'resolving')
        )
        AND NOT EXISTS (
          SELECT 1 FROM tool_calls c WHERE c.run_id = t.run_id AND c.status = 'open'
        )";

fn candidates(
    db: &Arc<LocalDb>,
    started_by: i64,
    only_turn: &str,
) -> Result<Vec<UnattachedTurn>, String> {
    let db = db.clone();
    let only_turn = only_turn.to_string();
    run_db_blocking(move || async move {
        db.query_all(CANDIDATE_SQL, (started_by, only_turn), |row| {
            Ok(UnattachedTurn {
                turn_id: row.text(0)?,
                run_id: row.text(1)?,
                session_id: row.text(2)?,
                job_id: row.text(3)?,
            })
        })
        .await
        .map_err(|error| error.to_string())
    })
}

pub(crate) fn codex_turn_still_unattached(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    owner: &ProcessTurnOwner,
) -> bool {
    if !orch.process_state.is_turn_owner_current(owner) {
        return false;
    }
    match candidates(db, i64::MAX, owner.turn_id()) {
        Ok(found) => found
            .iter()
            .any(|turn| orch.claimed_launch_run(&turn.job_id).is_none()),
        Err(error) => {
            log::error!(
                "could not recheck unattached Codex turn {}: {error}",
                owner.turn_id()
            );
            false
        }
    }
}

// WHY: a missing lease says nobody watches the turn, not that it stopped, so the reader is asked to
// attach it and the watchdog it arms decides the rest. When it cannot, the messages Codex sends for
// the thread are the evidence instead, because the router sees them with or without a reader.
#[doc(hidden)]
pub fn sweep_unattached_codex_turns_at(
    orch: &Orchestrator,
    now: i64,
    stalled_after: Duration,
) -> usize {
    let db = orch.db.local.clone();
    match candidates(&db, now - UNATTACHED_GRACE_SECS, "") {
        Ok(found) => found
            .iter()
            .filter(|turn| attach_or_end(orch, &db, turn, stalled_after))
            .count(),
        Err(error) => {
            log::error!("unattached Codex turn sweep failed to load candidates: {error}");
            0
        }
    }
}

fn attach_or_end(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    turn: &UnattachedTurn,
    stalled_after: Duration,
) -> bool {
    let (run_id, turn_id) = (&turn.run_id, &turn.turn_id);
    // WHY: a turn whose delivery Codex never confirmed can still read as running, but its process does
    // not hold it until Codex announces it, so it is left to its own recovery.
    let Some(owner) = orch.process_state.capture_turn_owner(run_id, turn_id) else {
        return false;
    };
    let launching = matches!(
        orch.job_launch_lock(&turn.job_id).try_lock(),
        Err(std::sync::TryLockError::WouldBlock)
    );
    if launching || !codex_turn_still_unattached(orch, db, &owner) {
        return false;
    }
    let reported = crate::backends::stdin::codex_turns_in_progress(
        &orch.process_state,
        run_id,
        Instant::now() + CODEX_ANSWER_WAIT,
    );
    let delivered = match crate::backends::stdin::delivery_receipt(&orch.process_state, run_id) {
        Some(cairn_models::interface::rewind::DeliveryReceipt::Codex { turn_id, .. }) => {
            Some(turn_id)
        }
        _ => None,
    };
    let running = reported
        .as_ref()
        .ok()
        .and_then(|turns| turns.first().cloned());
    let provider_turn = running.or(delivered);
    let answer = provider_turn.as_deref().map(|provider_turn| {
        orch.process_state
            .attach_requests
            .ask(&owner, provider_turn, ATTACH_ANSWER_WAIT)
    });
    let silent_for = || crate::backends::stdin::codex_silent_for(&orch.process_state, run_id);
    let silence = silent_for();
    log::warn!(
        "codex_turn_unattached run={run_id} provider_turn={provider_turn:?} cairn_turn={turn_id} reason=no_watchdog_lease in_progress={reported:?} attach={answer:?} silent_for={silence:?}"
    );
    if answer == Some(AttachAnswer::Attached) {
        return true;
    }
    let over =
        reported.is_ok_and(|turns| turns.is_empty()) && answer != Some(AttachAnswer::NoAnswer);
    let evidence = match (&provider_turn, silence) {
        (None, _) if over => "Codex reports no turn for this Cairn turn".to_string(),
        (Some(id), _) if over => {
            format!("Codex reports turn {id} over, and Cairn could not attach it")
        }
        (_, Some(silence)) if silence >= stalled_after => format!(
            "Codex sent nothing for {} seconds with no tool running, and Cairn could not attach its turn",
            silence.as_secs()
        ),
        _ => return true,
    };
    let ended = super::stop::kill_session_if(
        orch,
        run_id,
        super::WATCHDOG_ARM_FAILED_EXIT_REASON,
        super::TerminalPolicy::Keep,
        || {
            let still = codex_turn_still_unattached(orch, db, &owner)
                && (over || silent_for().is_some_and(|silence| silence >= stalled_after));
            if still {
                insert_error_event(orch, run_id, Some(&turn.session_id), &evidence);
                record_unwatched_end(orch, db, run_id, &evidence);
            }
            still
        },
    );
    ended.unwrap_or_else(|error| {
        log::error!("could not end unattached Codex run {run_id}: {error}");
        false
    })
}

pub(crate) fn sweep_unattached_codex_turns(orch: &Orchestrator) -> usize {
    sweep_unattached_codex_turns_at(orch, chrono::Utc::now().timestamp(), STALLED_AFTER)
}

// WHY: a session whose shared server is lost moves to a new process under the same run id, so a
// reader may end only the process it was registered for.
#[doc(hidden)]
pub fn end_unwatched_codex_run(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    registration: &ProcessIdentity,
    evidence: &str,
) -> Result<bool, String> {
    let run_id = registration.run_id();
    super::stop::kill_session_if(
        orch,
        run_id,
        super::WATCHDOG_ARM_FAILED_EXIT_REASON,
        super::TerminalPolicy::Keep,
        || {
            let current = orch.process_state.is_process_identity_current(registration);
            if current {
                record_unwatched_end(orch, db, run_id, evidence);
            }
            current
        },
    )
}

fn record_unwatched_end(orch: &Orchestrator, db: &Arc<LocalDb>, run_id: &str, evidence: &str) {
    super::record_run_cause_if_active(orch, run_id, evidence);
    if let Err(error) = tell_next_turn(db, run_id) {
        log::warn!("could not tell the next turn after run {run_id} what it left behind: {error}");
    }
}

fn tell_next_turn(db: &Arc<LocalDb>, run_id: &str) -> Result<(), String> {
    let db = db.clone();
    let run_id = run_id.to_string();
    run_db_blocking(move || async move {
        let job_id = db
            .query_opt_text("SELECT job_id FROM runs WHERE id = ?1", (run_id.clone(),))
            .await
            .map_err(|error| error.to_string())?;
        let Some(job_id) = job_id else {
            return Ok(());
        };
        push(
            &db,
            &job_id,
            "Cairn ended your previous process because it could not follow the turn it was running, \
             so your transcript may be missing work from that turn. Tool calls it made may already \
             have taken effect. Check the branch and anything it wrote before repeating them.",
            Wake::Passive,
            Boundary::Event,
            &format!("codex-unwatched:{run_id}"),
        )
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
    })
}
