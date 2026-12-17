//! Canonical exactly-once recovery for an expired provider-progress watchdog.

use std::sync::Arc;

use crate::execution::jobs::{
    continue_job_launch_locked_for_recovery, RecoveryContinuation, ResumeContext,
};
use crate::models::CodexRetryTerminal;
use crate::orchestrator::Orchestrator;
use crate::runs::watchdog_ledger::{
    append_watchdog_lifecycle, claim_watchdog_recovery_at_deadline, finish_watchdog_recovery,
    finish_watchdog_recovery_conn, get_watchdog_lease, owns_watchdog_recovery_claim,
    record_pending_recovery_successor, reserve_watchdog_successor, NewWatchdogLifecycle,
    WatchdogIdentity, WatchdogLeaseState, WatchdogLifecycleKind, WatchdogPhase,
    WatchdogRetryExpiry,
};
use cairn_core_base::storage::{run_db_blocking, LocalDb, RowExt};

use super::{kill_session_with_reason, TerminalPolicy, PROVIDER_SILENCE_RECOVERY_EXIT_REASON};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderWatchdogRecovery {
    LostClaim,
    PreservedUncertain {
        reason: String,
    },
    Recovered {
        reason: String,
        successor: Option<(String, String)>,
    },
    Queued {
        reason: String,
        successor: (String, String),
    },
}

/// Seams for tests that must order a recovery against the session reader's
/// completion of the turn it interrupted. Tests share one process, so a hook is
/// registered for one database and fires only for work acting on it.
#[cfg(test)]
pub(crate) mod test_hooks {
    use cairn_core_base::storage::LocalDb;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    pub(crate) enum Seam {
        /// In recovery, once the reader has settled the turn an exact interrupt
        /// ended, before recovery takes the job's launch lock to confirm it
        /// still owns the job and launch the successor.
        BeforeSuccessorOwnershipCheck,
        /// In the reader's warm transition, once the completed turn is settled
        /// and the process parked warm, before the job's turn-end (its status
        /// recompute and the rest) runs.
        BeforeWarmTurnEnd,
        /// Once recovery has written its outcome, before it recomputes the
        /// job its released claim leaves on a cut turn.
        OutcomeRecorded,
        /// At the start of the named step of a turn-end tail.
        TurnEndTailStep(&'static str),
    }

    pub(crate) type Hook = Arc<dyn Fn() + Send + Sync>;
    static HOOKS: Mutex<Vec<(usize, Seam, Hook)>> = Mutex::new(Vec::new());

    fn key(db: &Arc<LocalDb>) -> usize {
        Arc::as_ptr(db) as usize
    }

    /// Unregisters its hook when dropped.
    pub(crate) struct HookGuard(usize, Seam);

    impl Drop for HookGuard {
        fn drop(&mut self) {
            HOOKS
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .retain(|(key, seam, _)| (*key, *seam) != (self.0, self.1));
        }
    }

    /// Run `hook` whenever work on `db` reaches `seam`.
    pub(crate) fn set(db: &Arc<LocalDb>, seam: Seam, hook: Hook) -> HookGuard {
        let key = key(db);
        HOOKS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push((key, seam, hook));
        HookGuard(key, seam)
    }

    pub(crate) fn reach(db: &Arc<LocalDb>, seam: Seam) {
        let key = key(db);
        let hook = HOOKS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .find(|(registered, at, _)| (*registered, *at) == (key, seam))
            .map(|(_, _, hook)| hook.clone());
        if let Some(hook) = hook {
            hook();
        }
    }
}

/// How long a successor waits for the session's reader to settle the turn an
/// acknowledged interrupt ended.
const INTERRUPTED_TURN_SETTLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Whether the reader has settled `turn_id`, waiting up to `timeout` for it.
fn await_turn_settled(
    db: Arc<LocalDb>,
    turn_id: &str,
    timeout: std::time::Duration,
) -> Result<bool, String> {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let state = run_db_blocking({
            let db = db.clone();
            let turn_id = turn_id.to_string();
            move || async move {
                db.query_opt("SELECT state FROM turns WHERE id = ?1", (turn_id,), |row| {
                    row.text(0)
                })
                .await
                .map_err(|error| error.to_string())
            }
        })?;
        if state.as_deref() != Some("running") {
            return Ok(true);
        }
        if std::time::Instant::now() >= deadline {
            return Ok(false);
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

/// Whether this recovery still owns the exact job coordinate it claimed.
///
/// This used to be `require_fresh_successor_session`, which wrote
/// `needs_fresh_session = 1` under the same predicate so the successor would
/// start on a replacement session. A provider that stopped emitting for the
/// watchdog interval is uncertainty, not evidence that its thread is dead, and
/// CAIRN-4603 already established that uncertainty may not replace a native
/// conversation. The successor now resumes the same session; if the provider
/// really cannot resolve it, the backend says so on the resume attempt and the
/// digest-reseed fallback rebuilds from the transcript with a visible notice.
/// The predicate itself is kept, because a recovery that lost its target must
/// still stand down rather than continue a job it no longer owns.
pub(super) fn still_owns_recovery_target(
    db: Arc<LocalDb>,
    identity: &WatchdogIdentity,
    target: &CurrentRecoveryTarget,
    claimed_at: i64,
) -> Result<bool, String> {
    let identity = identity.clone();
    let job_id = target.job_id.clone();
    let turn_id = target.cairn_turn_id.clone();
    run_db_blocking(move || async move {
        db.query_opt(
            "SELECT 1 FROM jobs
             WHERE id = ?1 AND current_session_id = ?2 AND current_turn_id = ?7
               AND EXISTS (
                 SELECT 1 FROM codex_watchdog_leases
                 WHERE run_id = ?3 AND session_id = ?2 AND provider_turn_id = ?4
                   AND generation = ?5 AND state = 'recovery_claimed' AND updated_at = ?6
               )",
            (
                job_id,
                identity.session_id,
                identity.run_id,
                identity.provider_turn_id,
                identity.generation,
                claimed_at,
                turn_id,
            ),
            |_| Ok(()),
        )
        .await
        .map(|row| row.is_some())
        .map_err(|error| error.to_string())
    })
}

/// Record that the watched turn had already reached its terminal state before
/// recovery arrived, and hand the lease its terminal reason.
///
/// Returns whether this recovery was in fact the settled kind. It reads the exact
/// job/turn/lease coordinate it claimed and writes nothing to the session.
///
/// It used to close that session with `provider_silence_already_terminal_reconciled`
/// and flag the job for a replacement, which is how 199 of the reference
/// install's 1,181 native-thread replacements happened: the turn had *completed
/// normally*, the watchdog merely noticed late, and the response was to discard a
/// healthy provider conversation. Killing the wedged process is recoverable
/// because a resume spawns another one against the same native thread; closing
/// the session is not, and nothing about a late notification says the thread
/// stopped being resumable (CAIRN-4618).
pub(super) fn finish_settled_recovery(
    db: Arc<LocalDb>,
    identity: &WatchdogIdentity,
    target: &CurrentRecoveryTarget,
    claimed_at: i64,
    now: i64,
) -> Result<bool, String> {
    let identity = identity.clone();
    let job_id = target.job_id.clone();
    let turn_id = target.cairn_turn_id.clone();
    run_db_blocking(move || async move {
        db.write(|conn| {
            let identity = identity.clone();
            let job_id = job_id.clone();
            let turn_id = turn_id.clone();
            Box::pin(async move {
                let mut settled = conn
                    .query(
                        "SELECT r.exit_reason FROM jobs j
                         JOIN turns t ON t.id = j.current_turn_id
                         JOIN sessions s ON s.id = j.current_session_id
                         JOIN codex_watchdog_leases w
                           ON w.run_id = ?1 AND w.session_id = ?2
                          AND w.provider_turn_id = ?3 AND w.generation = ?4
                         JOIN runs r ON r.id = w.run_id
                         WHERE j.id = ?5 AND j.current_session_id = ?2
                           AND j.current_turn_id = ?6 AND j.status IN ('blocked', 'complete')
                           AND s.status = 'open'
                           AND t.state = 'complete'
                           AND w.state = 'recovery_claimed' AND w.updated_at = ?7",
                        (
                            identity.run_id.as_str(),
                            identity.session_id.as_str(),
                            identity.provider_turn_id.as_str(),
                            identity.generation.as_str(),
                            job_id.as_str(),
                            turn_id.as_str(),
                            claimed_at,
                        ),
                    )
                    .await?;
                let Some(settled) = settled.next().await? else {
                    return Ok(false);
                };
                let reason = if settled.opt_text(0)?.as_deref()
                    == Some(crate::runs::outage::RUNNER_OUTAGE_RECOVERY)
                {
                    crate::runs::outage::RUNNER_OUTAGE_RECOVERY
                } else {
                    ALREADY_TERMINAL_RECONCILED_REASON
                };
                let finished = conn
                    .execute(
                        "UPDATE codex_watchdog_leases
                         SET state = 'terminalized', terminal_reason = ?1, updated_at = ?2
                         WHERE run_id = ?3 AND session_id = ?4 AND provider_turn_id = ?5
                           AND generation = ?6 AND state = 'recovery_claimed' AND updated_at = ?7",
                        (
                            reason,
                            now,
                            identity.run_id.as_str(),
                            identity.session_id.as_str(),
                            identity.provider_turn_id.as_str(),
                            identity.generation.as_str(),
                            claimed_at,
                        ),
                    )
                    .await?;
                if finished != 1 {
                    return Err(cairn_core_base::storage::DbError::internal(
                        "settled watchdog recovery lost its durable claim",
                    ));
                }
                Ok(true)
            })
        })
        .await
        .map_err(|error| error.to_string())
    })
}

fn recovery_claim_is_owned(
    db: Arc<LocalDb>,
    identity: &WatchdogIdentity,
    claimed_at: i64,
) -> Result<bool, String> {
    let identity = identity.clone();
    run_db_blocking(move || async move {
        owns_watchdog_recovery_claim(&db, &identity, claimed_at)
            .await
            .map_err(|error| error.to_string())
    })
}

pub(super) struct CurrentRecoveryTarget {
    pub(super) job_id: String,
    pub(super) cairn_turn_id: String,
    pub(super) turn_state: String,
    pub(super) job_status: String,
    /// The state of the Cairn turn the lease itself names. Claude and
    /// Antigravity leases name the Cairn turn; a Codex lease names the
    /// provider's own turn, which no `turns` row carries, so it is `None`.
    pub(super) lease_turn_state: Option<String>,
}

pub(crate) const ALREADY_TERMINAL_RECONCILED_REASON: &str =
    "provider_silence_already_terminal_reconciled";
/// The lease's turn had already ended when recovery came to act on it, so the
/// recovery stood down: nothing killed, no successor reserved.
pub(crate) const TARGET_TURN_COMPLETED_REASON: &str = "target_turn_completed";
pub(super) const RECOVERY_SUCCESSOR_BUDGET: i64 = 3;
pub(super) const RECOVERY_SUCCESSOR_WINDOW_SECS: i64 = 30 * 60;

/// The triggers that will resume a job on their own, so recovery has no need to
/// mint a successor for it.
///
/// Named as a constant because it has a second reader. The stalled-child sweep
/// must agree with recovery, exactly, about which jobs resume themselves: this
/// is the predicate that makes recovery DECLINE to start a successor
/// ([`recover_provider_watchdog`] returns `Recovered { successor: None }` on
/// it), and a job left session-less on purpose for that reason is waiting, not
/// stalled. Two copies of this question would eventually disagree, and the
/// disagreement would surface as a parent being told that recovery had
/// exhausted its attempts on a child that recovery had deliberately left alone.
pub(super) const PENDING_RESUME_TRIGGER_SQL: &str = "SELECT 1 WHERE
               EXISTS (SELECT 1 FROM queued_messages WHERE job_id = ?1 AND delivered_at IS NULL)
               OR EXISTS (SELECT 1 FROM agent_waits WHERE job_id = ?1 AND state IN ('pending', 'resolving'))
               OR EXISTS (SELECT 1 FROM jobs WHERE parent_job_id = ?1 AND status NOT IN ('complete', 'failed', 'cancelled'))
               OR EXISTS (
                 SELECT 1 FROM wake_subscriptions
                 WHERE job_id = ?1 AND state IN ('active', 'muted')
                   AND NOT (created_by = 'system' AND source_kind IN ('user', 'peer'))
               )
             LIMIT 1";

pub(crate) fn has_pending_resume_trigger(db: Arc<LocalDb>, job_id: &str) -> Result<bool, String> {
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        db.query_opt(PENDING_RESUME_TRIGGER_SQL, (job_id,), |_| Ok(()))
            .await
            .map(|row| row.is_some())
            .map_err(|error| error.to_string())
    })
}

/// [`has_pending_resume_trigger`] for a caller already inside a runtime.
pub(super) async fn has_pending_resume_trigger_async(
    db: &LocalDb,
    job_id: &str,
) -> Result<bool, String> {
    db.query_opt(
        PENDING_RESUME_TRIGGER_SQL,
        (job_id.to_string(),),
        |_| Ok(()),
    )
    .await
    .map(|row| row.is_some())
    .map_err(|error| error.to_string())
}

/// Whether the job a settled reconciliation just published still needs someone
/// to move it — asked after `recompute_job`, which may have advanced it.
///
/// Together with `target.job_status`, this replaces the `needs_fresh_session = 1`
/// read that used to gate the successor. That flag was doing two unrelated jobs
/// at once: recording that the job was blocked when recovery claimed it, and
/// requiring the successor to start on a replacement conversation. Only the first
/// was ever wanted here, and the target already carries it (CAIRN-4618).
fn job_is_still_live(db: Arc<LocalDb>, job_id: &str) -> Result<bool, String> {
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        db.query_opt(
            "SELECT 1 FROM jobs WHERE id = ?1 AND status IN ('blocked', 'running')",
            (job_id,),
            |_| Ok(()),
        )
        .await
        .map(|row| row.is_some())
        .map_err(|error| error.to_string())
    })
}

/// Recompute the job of `identity`'s run, once no recovery holds a claim on
/// its run and session, when the latest turn there is one the watchdog's
/// interrupt cut off.
///
/// While a recovery holds its claim on a watchdog-cut turn, the status
/// projection reads the turn as live work (`TurnFacts::live` in
/// cairn-workflow), so every recompute in that window, the session reader's
/// turn-end among them, holds the job `running` for the recovery to decide.
/// A recovery that launches a successor moves the job's head to it, and the
/// successor's own end settles the job. Every other exit releases the claim and
/// leaves the job resting on the cut turn, and this is the recompute that then
/// settles it: `idle`, `blocked` or `complete`, as the turn's own completion
/// would have.
///
/// Keyed on the run and session rather than the lease's turn id, because a
/// Codex lease names the provider's turn, which no `turns` row carries. The
/// status projection holds a cut turn by the same rule. Nor does it recompute
/// a cut turn the job has moved past: the turn must still be the job's work
/// head (`cairn_db::job_head`, which steps back past launches refused before
/// any process received them). A successor started since (by a message, the
/// operator, or a restart's resume) owns the job's status, and recomputing it
/// here would sweep its execution for nothing.
///
/// Returns what it did, or `None` when it could not say (the read or the
/// recompute failed): a give-up notice is ready for its filer only on an
/// answer.
fn settle_job_released_by_recovery(
    orch: &Orchestrator,
    identity: &WatchdogIdentity,
) -> Option<super::watchdog_notice::Settlement> {
    use super::watchdog_notice::Settlement;
    let job_id = owning_db_for_identity(orch, identity).and_then(|db| {
        let identity = identity.clone();
        run_db_blocking(move || async move {
            db.read(|conn| {
                let identity = identity.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT t.id, t.job_id FROM turns t
                             WHERE t.run_id = ?1 AND t.session_id = ?2
                               AND t.state = 'interrupted' AND t.end_reason = 'watchdog_recovery'
                               AND NOT EXISTS (
                                 SELECT 1 FROM codex_watchdog_leases w
                                 WHERE w.run_id = ?1 AND w.session_id = ?2
                                   AND w.state = 'recovery_claimed'
                               )
                             ORDER BY t.sequence DESC LIMIT 1",
                            cairn_db::turso::params![
                                identity.run_id.as_str(),
                                identity.session_id.as_str()
                            ],
                        )
                        .await?;
                    let Some(row) = rows.next().await? else {
                        return Ok(None);
                    };
                    let (cut_turn_id, job_id) = (row.text(0)?, row.text(1)?);
                    drop(rows);
                    let head = cairn_db::job_head::work_head_turn_conn(conn, &job_id).await?;
                    Ok(head.filter(|head| head.id == cut_turn_id).map(|_| job_id))
                })
            })
            .await
            .map_err(|error| error.to_string())
        })
    });
    match job_id {
        Ok(Some(job_id)) => match crate::execution::advancement::recompute_job(orch, &job_id) {
            Ok(_) => Some(Settlement::Settled),
            Err(error) => {
                log::error!(
                    "failed to recompute job {job_id} after watchdog recovery released its turn: {error}"
                );
                None
            }
        },
        Ok(None) => Some(Settlement::NothingToSettle),
        Err(error) => {
            log::error!(
                "failed to read the job watchdog recovery of run {} released: {error}",
                identity.run_id
            );
            None
        }
    }
}

/// The periodic owner of watchdog give-up notices: settle every give-up whose
/// settlement is not recorded, then deliver the ready filer notices still
/// owed. Returns how many filers were told.
///
/// A give-up's recovery settles and delivers it itself; this finishes what a
/// restart or a failure interrupted. The settlement is the one recovery runs
/// on release ([`settle_job_released_by_recovery`]), so it recomputes only a
/// job resting on the released, watchdog-cut turn, exactly as that recovery
/// would have. Delivery itself recomputes nothing.
pub(crate) async fn sweep_give_up_notices(orch: &Orchestrator, db: &LocalDb) -> usize {
    let now = chrono::Utc::now().timestamp();
    match super::watchdog_notice::unready_give_ups(db, now).await {
        Ok(pending) => {
            for identity in pending {
                let Some(settlement) = settle_job_released_by_recovery(orch, &identity) else {
                    continue;
                };
                if let Err(error) =
                    super::watchdog_notice::mark_ready(db, &identity, settlement, now).await
                {
                    log::warn!(
                        "failed to record the settlement of the watchdog give-up of run {}: {error}",
                        identity.run_id
                    );
                }
            }
        }
        Err(error) => log::warn!("failed to read unsettled watchdog give-ups: {error}"),
    }
    super::watchdog_notice::deliver_owed_filer_notices(orch, db).await
}

fn record_successor_on_lease(
    db: Arc<LocalDb>,
    identity: &WatchdogIdentity,
    successor_run_id: &str,
    successor_turn_id: Option<&str>,
    now: i64,
) {
    let identity = identity.clone();
    let successor_run_id = successor_run_id.to_string();
    let successor_turn_id = successor_turn_id.map(str::to_string);
    if let Err(error) = run_db_blocking(move || async move {
        crate::runs::watchdog_ledger::record_recovery_successor(
            &db,
            &identity,
            &successor_run_id,
            successor_turn_id.as_deref(),
            now,
        )
        .await
        .map_err(|error| error.to_string())
    }) {
        // The successor is already running; a lost bookkeeping write must not
        // unwind it. The cost of the miss is one redundant sweep candidate,
        // which `has_pending_resume_trigger` and the successor budget bound.
        log::warn!("failed to record watchdog recovery successor on its lease: {error}");
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SuccessorReservation {
    Reserved,
    BudgetExhausted,
    Undetermined(String),
}

fn reserve_recovery_successor(
    db: Arc<LocalDb>,
    identity: &WatchdogIdentity,
    job_id: &str,
    now: i64,
) -> SuccessorReservation {
    let identity = identity.clone();
    let job_id = job_id.to_string();
    match run_db_blocking(move || async move {
        reserve_watchdog_successor(
            &db,
            &identity,
            &job_id,
            now.saturating_sub(RECOVERY_SUCCESSOR_WINDOW_SECS),
            RECOVERY_SUCCESSOR_BUDGET,
            now,
        )
        .await
        .map_err(|error| error.to_string())
    }) {
        Ok(true) => SuccessorReservation::Reserved,
        Ok(false) => SuccessorReservation::BudgetExhausted,
        Err(error) => SuccessorReservation::Undetermined(error),
    }
}

/// Recover one exact provider turn after its durable watchdog expires.
///
/// The lease claim is the ownership boundary shared by the live worker and every
/// reconciler. All destructive work happens only after that claim and a fresh
/// check of the run, session, and Cairn head turn. A stale claimant therefore
/// cannot kill a normally completed turn or a successor that already replaced it.
///
/// However it ends, a job left resting on a turn the watchdog cut off is
/// recomputed once the claim is released ([`settle_job_released_by_recovery`]).
/// A recovery that gave up then tells the node's filer, after that recompute,
/// so the notice says what the node settled as ([`super::watchdog_notice`]).
pub fn recover_provider_watchdog(
    orch: &Orchestrator,
    identity: &WatchdogIdentity,
    now: i64,
) -> Result<ProviderWatchdogRecovery, String> {
    recover_provider_watchdog_at_deadline(orch, identity, now, None)
}

pub(crate) fn recover_provider_watchdog_at_deadline(
    orch: &Orchestrator,
    identity: &WatchdogIdentity,
    now: i64,
    observed_deadline: Option<i64>,
) -> Result<ProviderWatchdogRecovery, String> {
    let recovery = recover_claimed_watchdog_turn(orch, identity, now, observed_deadline);
    #[cfg(test)]
    if let Ok(db) = owning_db_for_identity(orch, identity) {
        test_hooks::reach(&db, test_hooks::Seam::OutcomeRecorded);
    }
    let settlement = settle_job_released_by_recovery(orch, identity);
    if !matches!(
        recovery,
        Ok(ProviderWatchdogRecovery::LostClaim
            | ProviderWatchdogRecovery::Recovered { .. }
            | ProviderWatchdogRecovery::Queued { .. })
    ) {
        match (settlement, owning_db_for_identity(orch, identity)) {
            (Some(settlement), Ok(db)) => {
                super::watchdog_notice::tell_filer_after_settlement(
                    orch, db, identity, settlement,
                );
            }
            (None, _) => log::warn!(
                "recovery of run {} gave up but could not settle its job; its filer notice stays unready",
                identity.run_id
            ),
            (_, Err(error)) => log::warn!(
                "failed to resolve run {} to tell its filer recovery gave up: {error}",
                identity.run_id
            ),
        }
    }
    recovery
}

fn recover_claimed_watchdog_turn(
    orch: &Orchestrator,
    identity: &WatchdogIdentity,
    now: i64,
    observed_deadline: Option<i64>,
) -> Result<ProviderWatchdogRecovery, String> {
    let db = owning_db_for_identity(orch, identity)?;
    if defer_to_restart_resume(orch, &db, identity, now) {
        return Ok(ProviderWatchdogRecovery::LostClaim);
    }
    let outage = run_db_blocking({
        let orch = orch.clone();
        let db = db.clone();
        let run_id = identity.run_id.clone();
        move || async move {
            crate::runs::outage::inherited_outage(&orch, &db, &run_id, now)
                .await
                .map_err(|error| error.to_string())
        }
    })?;
    let recovery_reason = if outage.is_some() {
        crate::runs::outage::RUNNER_OUTAGE_RECOVERY
    } else {
        PROVIDER_SILENCE_RECOVERY_EXIT_REASON
    };
    let claimed_at = now;
    if !run_db_blocking({
        let db = db.clone();
        let identity = identity.clone();
        move || async move {
            claim_watchdog_recovery_at_deadline(&db, &identity, claimed_at, observed_deadline)
                .await
                .map_err(|e| e.to_string())
        }
    })? {
        return Ok(ProviderWatchdogRecovery::LostClaim);
    }
    record_lifecycle(
        db.clone(),
        identity,
        WatchdogLifecycleKind::RecoveryClaimed,
        Some(if outage.is_some() {
            recovery_reason
        } else {
            "provider_watchdog_expired"
        }),
        outage.as_ref().map(|outage| serde_json::json!(outage)),
        now,
    );

    let claimed_lease = run_db_blocking({
        let db = db.clone();
        let identity = identity.clone();
        move || async move {
            get_watchdog_lease(
                &db,
                &identity.run_id,
                &identity.session_id,
                &identity.provider_turn_id,
            )
            .await
            .map(|lease| {
                lease.filter(|lease| {
                    lease.identity == identity
                        && lease.state == WatchdogLeaseState::RecoveryClaimed
                        && lease.updated_at == claimed_at
                })
            })
            .map_err(|error| error.to_string())
        }
    })?;
    let Some(claimed_lease) = claimed_lease else {
        return Ok(ProviderWatchdogRecovery::LostClaim);
    };
    let phase = claimed_lease.phase;
    let retry_category = claimed_lease.retry_category();
    let retry_terminal = claimed_lease.retry_expiry().map(|expiry| match expiry {
        WatchdogRetryExpiry::Overload => CodexRetryTerminal::OverloadExpired,
        WatchdogRetryExpiry::Unclassified => CodexRetryTerminal::RetryExpired,
        WatchdogRetryExpiry::HourCap => CodexRetryTerminal::HourCap,
    });
    let target = match current_recovery_target(db.clone(), identity, claimed_at) {
        Ok(target) => target,
        Err(error) => {
            let reason = "watchdog_target_validation_failed";
            give_up_recovery(db, identity, claimed_at, reason, None, None, now)?;
            return Err(format!(
                "failed to validate watchdog recovery target for run {}: {error}",
                identity.run_id
            ));
        }
    };
    let Some(target) = target else {
        let reason = "watchdog_target_no_longer_current";
        record_lifecycle(
            db.clone(),
            identity,
            WatchdogLifecycleKind::TerminalizationSucceeded,
            Some(reason),
            Some(serde_json::json!({ "outcome": "target_absent_noop", "at": "claim" })),
            now,
        );
        finish_recovery(db, identity, claimed_at, reason, None, now)?;
        return Ok(ProviderWatchdogRecovery::Recovered {
            reason: reason.to_string(),
            successor: None,
        });
    };

    if !recovery_claim_is_owned(db.clone(), identity, claimed_at)? {
        return Ok(ProviderWatchdogRecovery::LostClaim);
    }
    if let Some(evidence) = lease_turn_ended(identity, &target) {
        return stand_down_stale_target(db, identity, claimed_at, evidence, &target, &target, now);
    }
    let settled_without_successor =
        target.turn_state == "complete" && target.job_status == "complete";
    // A pooled session's shared server is no process boundary: every phase
    // ends the exact turn and continues on the same thread, never by ending
    // a process its neighbours share.
    let pooled_session = orch
        .process_state
        .pooled_attachment(&identity.run_id)
        .filter(|attachment| {
            attachment.kind() == crate::backends::codex::pool::AttachmentKind::Session
        });
    if retry_terminal.is_none()
        && outage.is_none()
        && (phase == WatchdogPhase::PostToolContinuation || pooled_session.is_some())
        && !settled_without_successor
    {
        use cairn_models::interface::session::{ExactTurnInterrupt, ExactTurnInterruptError};
        // Who owns the turn as the interrupt goes out: evidence counts only
        // while that same registration and attachment still hold it.
        let pooled_owner = pooled_session.as_ref().and_then(|attachment| {
            orch.process_state
                .capture_process_identity(&identity.run_id)
                .map(|registration| (registration, attachment.identity().clone()))
        });
        let interrupted = crate::backends::stdin::interrupt_exact_turn(
            &orch.process_state,
            &identity.run_id,
            &identity.provider_turn_id,
            watchdog_interrupt_cause(phase),
        );
        let interrupt_returned = std::time::Instant::now();
        match interrupted {
            // This session cannot end one exact turn: end its process below.
            Err(ExactTurnInterruptError::Unsupported) => {}
            Ok(outcome) => {
                let reason = match outcome {
                    ExactTurnInterrupt::AlreadyTerminal { .. } => {
                        "post_tool_interrupt_already_terminal"
                    }
                    ExactTurnInterrupt::Acknowledged { .. } => "post_tool_interrupt_acknowledged",
                };
                record_lifecycle(
                    db.clone(),
                    identity,
                    WatchdogLifecycleKind::TerminalizationSucceeded,
                    Some(reason),
                    Some(serde_json::json!({
                        "provider_turn_id": identity.provider_turn_id,
                        "observation": format!("{outcome:?}")
                    })),
                    now,
                );
                if !recovery_claim_is_owned(db.clone(), identity, claimed_at)? {
                    return Ok(ProviderWatchdogRecovery::LostClaim);
                }
                return continue_after_exact_interrupt(
                    orch, db, identity, claimed_at, &target, outcome, now,
                );
            }
            Err(ExactTurnInterruptError::TargetAdvanced(error)) => {
                let reason = "post_tool_interrupt_target_advanced";
                record_lifecycle(
                    db.clone(),
                    identity,
                    WatchdogLifecycleKind::TerminalizationSucceeded,
                    Some(reason),
                    Some(serde_json::json!({
                        "error": error,
                        "outcome": "stale_target_noop"
                    })),
                    now,
                );
                finish_recovery(db, identity, claimed_at, reason, None, now)?;
                return Ok(ProviderWatchdogRecovery::Recovered {
                    reason: reason.to_string(),
                    successor: None,
                });
            }
            Err(
                error @ (ExactTurnInterruptError::Delivery(_)
                | ExactTurnInterruptError::Unacknowledged(_)),
            ) => {
                let reason = if matches!(error, ExactTurnInterruptError::Unacknowledged(_)) {
                    "post_tool_interrupt_ack_timeout"
                } else {
                    "post_tool_interrupt_delivery_failed"
                };
                record_lifecycle(
                    db.clone(),
                    identity,
                    WatchdogLifecycleKind::TerminalizationFailed,
                    Some(reason),
                    Some(serde_json::json!({
                        "error": error.to_string(),
                        "fallback": if pooled_session.is_some() {
                            "await_terminal_evidence"
                        } else {
                            "end_process"
                        }
                    })),
                    now,
                );
                if let (Some(attachment), Some(owner)) = (&pooled_session, &pooled_owner) {
                    return pooled_interrupt_unconfirmed(
                        orch,
                        db,
                        identity,
                        claimed_at,
                        &target,
                        attachment,
                        owner,
                        interrupt_returned + POOLED_INTERRUPT_EVIDENCE_WINDOW,
                        now,
                    );
                }
                // Nothing but this recovery would ever continue the job: no
                // provider resumes a turn left in doubt, and a Codex goal does
                // not continue after an interrupt (pinned by the codex-contract
                // case `interrupt_does_not_continue_an_active_goal`). So the
                // process is ended below like any silent provider's, and the
                // successor resumes the same native session. The control took
                // the interrupt's cause back, so a late abort from the old
                // process is not read as this recovery's, and the kill fences
                // its reader before the successor starts.
            }
        }
    }
    // Everything below ends the run's process. A claim is taken on a deadline
    // that passed earlier, and the turn it names may have completed (and the
    // job moved on) since, so the turn is judged again at the moment of acting,
    // under the lock that admits the job's next turn.
    let launch_lock = orch.job_launch_lock(&target.job_id);
    let check_guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let claimed_target = target;
    let target = match current_recovery_target(db.clone(), identity, claimed_at) {
        Ok(Some(target)) => target,
        Ok(None) => {
            drop(check_guard);
            let reason = "watchdog_target_no_longer_current";
            record_lifecycle(
                db.clone(),
                identity,
                WatchdogLifecycleKind::TerminalizationSucceeded,
                Some(reason),
                Some(serde_json::json!({ "outcome": "target_absent_noop", "at": "revalidation" })),
                now,
            );
            finish_recovery(db, identity, claimed_at, reason, None, now)?;
            return Ok(ProviderWatchdogRecovery::Recovered {
                reason: reason.to_string(),
                successor: None,
            });
        }
        Err(error) => {
            drop(check_guard);
            let reason = "watchdog_target_validation_failed";
            give_up_recovery(
                db,
                identity,
                claimed_at,
                reason,
                Some(&claimed_target),
                None,
                now,
            )?;
            return Err(format!(
                "failed to revalidate watchdog recovery target for run {}: {error}",
                identity.run_id
            ));
        }
    };
    if let Some(evidence) = watched_turn_end(orch, identity, &claimed_target, &target) {
        drop(check_guard);
        return stand_down_stale_target(
            db,
            identity,
            claimed_at,
            evidence,
            &claimed_target,
            &target,
            now,
        );
    }
    if let Some(cause) = retry_terminal {
        let reason = cause.exit_reason();
        if !matches!(target.turn_state.as_str(), "pending" | "running") {
            drop(check_guard);
            return stand_down_stale_target(
                db,
                identity,
                claimed_at,
                "retry_turn_settled",
                &claimed_target,
                &target,
                now,
            );
        }
        let completion = orch.claim_terminal_completion(&identity.run_id, &target.cairn_turn_id);
        let recorded = match completion.as_ref() {
            Some(_) => super::finalize::record_codex_retry_terminal(
                orch,
                &identity.run_id,
                &target.cairn_turn_id,
                cause,
            ),
            None => Ok(false),
        };
        drop(check_guard);
        if matches!(recorded, Ok(false)) {
            drop(completion);
            return stand_down_stale_target(
                db,
                identity,
                claimed_at,
                "retry_settlement_not_owned",
                &claimed_target,
                &target,
                now,
            );
        }
        let terminalized = recorded.and_then(|recorded| {
            if !recorded {
                return Ok(false);
            }
            let terminals = if super::finalize::run_fails_terminally(orch, &identity.run_id) {
                TerminalPolicy::Finalize
            } else {
                TerminalPolicy::Keep
            };
            super::stop::teardown_process(orch, &identity.run_id, terminals, reason)?;
            // No provider abort is guaranteed. Keep cut evidence on the exact
            // turn even if the process disappeared without sending a frame.
            crate::backends::codex::store_usage_result_event(
                orch,
                &db,
                &orch.services.emitter,
                &identity.run_id,
                Some(&identity.session_id),
                Some(&target.cairn_turn_id),
                "result:interrupted",
                false,
                Default::default(),
                true,
                Some(serde_json::json!({
                    "exitReason": PROVIDER_SILENCE_RECOVERY_EXIT_REASON,
                    "retryTerminalReason": reason,
                    "retryCategory": retry_category,
                    "providerTurnId": identity.provider_turn_id,
                })),
            );
            Ok(true)
        });
        drop(completion);
        let terminalized = terminalized.and_then(|recorded| {
            if recorded {
                super::finalize::finalize_codex_retry_cut(orch, &identity.run_id)?;
            }
            Ok(())
        });
        record_lifecycle(
            db.clone(),
            identity,
            if terminalized.is_ok() {
                WatchdogLifecycleKind::TerminalizationSucceeded
            } else {
                WatchdogLifecycleKind::TerminalizationFailed
            },
            Some(reason),
            Some(serde_json::json!({
                "exitReason": PROVIDER_SILENCE_RECOVERY_EXIT_REASON,
                "error": terminalized.as_ref().err(),
            })),
            now,
        );
        if let Err(error) = terminalized {
            give_up_recovery(
                db,
                identity,
                claimed_at,
                reason,
                Some(&target),
                Some(&error),
                now,
            )?;
            return Err(error);
        }
        finish_recovery(db, identity, claimed_at, reason, None, now)?;
        return Ok(ProviderWatchdogRecovery::Recovered {
            reason: reason.to_string(),
            successor: None,
        });
    }
    // Reached with a settled turn only when this host holds no process for the
    // run: the kill then has nothing to stop and finalizes the orphaned row.
    let settled_without_successor =
        target.turn_state == "complete" && target.job_status == "complete";
    if outage.is_none() && !settled_without_successor {
        match reserve_recovery_successor(db.clone(), identity, &target.job_id, now) {
            SuccessorReservation::Reserved => {}
            SuccessorReservation::BudgetExhausted => {
                drop(check_guard);
                give_up_recovery(
                    db,
                    identity,
                    claimed_at,
                    "provider_silence_recovery_budget_exhausted",
                    Some(&target),
                    None,
                    now,
                )?;
                return Err(format!(
                    "watchdog recovery budget exhausted for job {}",
                    target.job_id
                ));
            }
            SuccessorReservation::Undetermined(error) => {
                drop(check_guard);
                record_lifecycle(
                    db.clone(),
                    identity,
                    WatchdogLifecycleKind::SuccessorFailed,
                    Some("provider_silence_recovery_reservation_failed"),
                    Some(serde_json::json!({ "error": error })),
                    now,
                );
                give_up_recovery(
                    db,
                    identity,
                    claimed_at,
                    "provider_silence_recovery_reservation_failed",
                    Some(&target),
                    None,
                    now,
                )?;
                return Err(format!(
                    "failed to reserve watchdog successor for job {}: {error}",
                    target.job_id
                ));
            }
        }
    }
    // Exit bookkeeping can resume the job and must run outside the launch lock.
    drop(check_guard);
    // The job continues in a successor, so its background terminals stay up for
    // it: a compile or dev server is the job's work, not the silent process's.
    if let Err(error) = kill_session_with_reason(
        orch,
        &identity.run_id,
        recovery_reason,
        TerminalPolicy::Keep,
    ) {
        record_lifecycle(
            db.clone(),
            identity,
            WatchdogLifecycleKind::TerminalizationFailed,
            Some(if outage.is_some() {
                recovery_reason
            } else {
                "provider_silence_terminalization_failed"
            }),
            Some(serde_json::json!({ "error": error })),
            claimed_at,
        );
        give_up_recovery(
            db,
            identity,
            claimed_at,
            if outage.is_some() {
                recovery_reason
            } else {
                "provider_silence_terminalization_failed"
            },
            Some(&target),
            None,
            now,
        )?;
        return Err(format!(
            "failed to terminalize watchdog run {} turn {}: {error}",
            identity.run_id, target.cairn_turn_id
        ));
    }

    let launch_guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    if finish_settled_recovery(db.clone(), identity, &target, claimed_at, now)? {
        let settled_reason = if outage.is_some() {
            recovery_reason
        } else {
            ALREADY_TERMINAL_RECONCILED_REASON
        };
        if let Err(error) = crate::execution::advancement::recompute_job(orch, &target.job_id) {
            log::error!(
                "failed to recompute job {} after settled watchdog recovery: {}",
                target.job_id,
                error
            );
        }
        record_lifecycle(
            db.clone(),
            identity,
            WatchdogLifecycleKind::TerminalizationSucceeded,
            Some(settled_reason),
            Some(serde_json::json!({
                "turn_id": target.cairn_turn_id,
                "observed_turn_state": target.turn_state,
                "observed_job_status": target.job_status,
                "outcome": "already_terminal_reconciled"
            })),
            now,
        );
        // `target.job_status` is the status read under this recovery's claim, so
        // it answers "was this job waiting when we arrived" without depending on
        // what the recompute above just did; `job_is_still_live` then confirms
        // the recompute did not already finish it.
        if target.job_status != "blocked"
            || !job_is_still_live(db.clone(), &target.job_id)?
            || has_pending_resume_trigger(db.clone(), &target.job_id)?
        {
            return Ok(ProviderWatchdogRecovery::Recovered {
                reason: settled_reason.to_string(),
                successor: None,
            });
        }
        let launch = continue_job_launch_locked_for_recovery(
            orch,
            &target.job_id,
            Some(ResumeContext {
                suppress_user_event: true,
                suppress_self_suspend_note: true,
                leave_goal_untouched: true,
                ..ResumeContext::default()
            }),
            launch_guard,
        )?;
        let (started, run, turn_id) = match launch {
            RecoveryContinuation::Started { run, turn_id } => (true, run, turn_id),
            RecoveryContinuation::Queued { run, turn_id } => (false, run, turn_id),
        };
        let successor = (run.id, turn_id);
        record_successor_on_lease(db.clone(), identity, &successor.0, Some(&successor.1), now);
        if started {
            record_lifecycle(
                db,
                identity,
                WatchdogLifecycleKind::SuccessorStarted,
                Some(settled_reason),
                Some(serde_json::json!({ "predecessor_turn_id": target.cairn_turn_id })),
                now,
            );
            return Ok(ProviderWatchdogRecovery::Recovered {
                reason: settled_reason.to_string(),
                successor: Some(successor),
            });
        }
        notify_watchdog_successor_started(db.clone(), &successor.0, &successor.1);
        if successor_is_started(orch, &successor) {
            return Ok(ProviderWatchdogRecovery::Recovered {
                reason: settled_reason.to_string(),
                successor: Some(successor),
            });
        }
        return Ok(ProviderWatchdogRecovery::Queued {
            reason: settled_reason.to_string(),
            successor,
        });
    }

    // The successor continues on the same session. A provider that stopped
    // emitting for the watchdog interval is silence, not a death certificate for
    // its thread: `continue_job_impl` resumes it natively, and if the provider
    // genuinely cannot resolve it, it says so on the resume attempt and the
    // digest-reseed fallback rebuilds from the transcript with a visible notice
    // (CAIRN-4603, CAIRN-4618). What still has to hold is ownership — a recovery
    // whose target moved on must stand down rather than continue a job it no
    // longer owns.
    if !still_owns_recovery_target(db.clone(), identity, &target, claimed_at)? {
        if !recovery_claim_is_owned(db.clone(), identity, claimed_at)? {
            return Ok(ProviderWatchdogRecovery::LostClaim);
        }
        let reason = "watchdog_target_advanced_during_recovery";
        finish_recovery(db, identity, claimed_at, reason, None, now)?;
        return Ok(ProviderWatchdogRecovery::Recovered {
            reason: reason.to_string(),
            successor: None,
        });
    }

    record_lifecycle(
        db.clone(),
        identity,
        WatchdogLifecycleKind::TerminalizationSucceeded,
        Some(recovery_reason),
        None,
        now,
    );

    launch_recovery_successor(
        orch,
        db,
        identity,
        claimed_at,
        &target,
        recovery_reason,
        if outage.is_some() {
            recovery_reason
        } else {
            "provider_silence_successor_failed"
        },
        launch_guard,
        now,
    )
}

/// Continue a job after an exact interrupt ended the watched turn: a successor
/// turn on the same session, which the run's warm process serves. This is the
/// only continuation for every provider. It makes no goal call: a Codex goal
/// set active on the idle thread would start a provider turn racing this
/// successor. For the same reason the successor's delivery leaves the goal as
/// it stands (`ResumeContext::leave_goal_untouched`): a paused goal stays
/// paused, as it was before the cut.
fn continue_after_exact_interrupt(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    identity: &WatchdogIdentity,
    claimed_at: i64,
    target: &CurrentRecoveryTarget,
    outcome: cairn_models::interface::session::ExactTurnInterrupt,
    now: i64,
) -> Result<ProviderWatchdogRecovery, String> {
    if matches!(
        outcome,
        cairn_models::interface::session::ExactTurnInterrupt::AlreadyTerminal { .. }
    ) {
        // The turn ended by itself; its own completion decided what follows.
        let reason = "post_tool_interrupt_already_terminal";
        finish_recovery(db, identity, claimed_at, reason, None, now)?;
        return Ok(ProviderWatchdogRecovery::Recovered {
            reason: reason.to_string(),
            successor: None,
        });
    }
    // The provider ended the turn and its reader settles it. A successor may
    // start on the process only after that, or the abort the reader has yet to
    // act on would be taken for the successor's turn.
    if !await_turn_settled(
        db.clone(),
        &target.cairn_turn_id,
        INTERRUPTED_TURN_SETTLE_TIMEOUT,
    )? {
        let reason = "post_tool_interrupt_settlement_pending";
        record_lifecycle(
            db.clone(),
            identity,
            WatchdogLifecycleKind::TerminalizationFailed,
            Some(reason),
            Some(serde_json::json!({ "turn_id": target.cairn_turn_id })),
            now,
        );
        give_up_recovery(db, identity, claimed_at, reason, Some(target), None, now)?;
        return Ok(ProviderWatchdogRecovery::PreservedUncertain {
            reason: reason.to_string(),
        });
    }
    #[cfg(test)]
    test_hooks::reach(&db, test_hooks::Seam::BeforeSuccessorOwnershipCheck);
    // Settlement parks the process warm under this same lock, so holding it
    // here means the successor finds the warm process. While this claim holds,
    // the projection reads the cut turn as live, so a recompute that ran since
    // the settlement (the reader's turn-end runs one concurrently) left the job
    // `running`; one that ended it (an operator cancel, a resolved issue) is
    // not continued.
    let launch_lock = orch.job_launch_lock(&target.job_id);
    let launch_guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if !still_owns_recovery_target(db.clone(), identity, target, claimed_at)?
        || !job_is_still_live(db.clone(), &target.job_id)?
    {
        drop(launch_guard);
        if !recovery_claim_is_owned(db.clone(), identity, claimed_at)? {
            return Ok(ProviderWatchdogRecovery::LostClaim);
        }
        let reason = "watchdog_target_advanced_during_recovery";
        finish_recovery(db, identity, claimed_at, reason, None, now)?;
        return Ok(ProviderWatchdogRecovery::Recovered {
            reason: reason.to_string(),
            successor: None,
        });
    }
    match reserve_recovery_successor(db.clone(), identity, &target.job_id, now) {
        SuccessorReservation::Reserved => {}
        SuccessorReservation::BudgetExhausted => {
            drop(launch_guard);
            give_up_recovery(
                db,
                identity,
                claimed_at,
                "provider_silence_recovery_budget_exhausted",
                Some(target),
                None,
                now,
            )?;
            return Err(format!(
                "watchdog recovery budget exhausted for job {}",
                target.job_id
            ));
        }
        SuccessorReservation::Undetermined(error) => {
            drop(launch_guard);
            let reason = "provider_silence_recovery_reservation_failed";
            record_lifecycle(
                db.clone(),
                identity,
                WatchdogLifecycleKind::SuccessorFailed,
                Some(reason),
                Some(serde_json::json!({ "error": error })),
                now,
            );
            give_up_recovery(db, identity, claimed_at, reason, Some(target), None, now)?;
            return Err(format!(
                "failed to reserve watchdog successor for job {}: {error}",
                target.job_id
            ));
        }
    }
    launch_recovery_successor(
        orch,
        db,
        identity,
        claimed_at,
        target,
        "post_tool_interrupt_successor",
        "post_tool_interrupt_successor_failed",
        launch_guard,
        now,
    )
}

/// How long past the bounded interrupt attempt a pooled turn whose interrupt
/// went unconfirmed may take to show it ended before recovery escalates.
const POOLED_INTERRUPT_EVIDENCE_WINDOW: std::time::Duration = std::time::Duration::from_secs(5);

/// What a pooled turn's settlement establishes for the watchdog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum TerminalEvidence {
    /// The turn's own reader, under the registration and attachment that
    /// owned the turn when it was interrupted, settled it from the provider's
    /// terminal, observed at this Unix-millisecond time before the deadline.
    Exact(i64),
    /// Someone else settled the turn or took the run: the loss of its server
    /// (a loss reason, or a fenced registration), a teardown, a reattach.
    /// That owner decides what follows, never the watchdog.
    OtherOwner,
    /// Nothing settled it before the deadline, or it was first seen settled
    /// after.
    None,
}

/// Wait until `deadline` for exact terminal evidence that `turn_id` ended.
/// A pooled turn's reader settles it only on the provider's terminal
/// notification for it, so a terminal row its run no longer tracks, seen
/// while `owner` (the registration and attachment that held the turn when
/// it was interrupted) still holds the run, is that terminal's witness. A
/// missing row, a row still running, or a turn its run still tracks is none.
pub(super) fn await_exact_terminal(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    run_id: &str,
    turn_id: &str,
    owner: &(
        crate::agent_process::process::ProcessIdentity,
        crate::backends::codex::pool::AttachmentIdentity,
    ),
    deadline: std::time::Instant,
) -> Result<TerminalEvidence, String> {
    let (registration, attachment) = owner;
    loop {
        let owned = orch.process_state.is_process_identity_current(registration)
            && orch
                .process_state
                .pooled_attachment(run_id)
                .is_some_and(|current| current.identity() == attachment);
        if !owned {
            return Ok(TerminalEvidence::OtherOwner);
        }
        let row = run_db_blocking({
            let db = db.clone();
            let turn_id = turn_id.to_string();
            move || async move {
                db.query_opt(
                    "SELECT state, end_reason FROM turns WHERE id = ?1",
                    (turn_id,),
                    |row| Ok((row.text(0)?, row.opt_text(1)?)),
                )
                .await
                .map_err(|error| error.to_string())
            }
        })?;
        let tracked = orch.process_state.get_current_turn_id(run_id).as_deref() == Some(turn_id);
        if let Some((state, end_reason)) = row.filter(|_| !tracked) {
            if !matches!(state.as_str(), "running" | "pending") {
                let by_loss = end_reason
                    .as_deref()
                    .and_then(|reason| reason.parse::<crate::models::TurnEndReason>().ok())
                    .is_some_and(|reason| {
                        matches!(
                            reason,
                            crate::models::TurnEndReason::CodexServerLost
                                | crate::models::TurnEndReason::CodexServerLostToolOutstanding
                                | crate::models::TurnEndReason::CodexPooledResumeFailed
                        )
                    });
                if by_loss {
                    return Ok(TerminalEvidence::OtherOwner);
                }
                return Ok(if std::time::Instant::now() <= deadline {
                    TerminalEvidence::Exact(chrono::Utc::now().timestamp_millis())
                } else {
                    TerminalEvidence::None
                });
            }
        }
        let now = std::time::Instant::now();
        if now >= deadline {
            return Ok(TerminalEvidence::None);
        }
        std::thread::sleep(std::time::Duration::from_millis(20).min(deadline - now));
    }
}

/// The interrupt of a pooled session's exact turn went unanswered.
/// Answering says nothing about the turn, so recovery waits until
/// `evidence_deadline` (the bounded interrupt attempt plus
/// [`POOLED_INTERRUPT_EVIDENCE_WINDOW`]) for the turn's own exact terminal
/// evidence, and starts no successor over a turn that may still be running.
/// Without it, a server that no longer answers is lost and its loss recovery
/// owns the turn; on one that answers, recovery lets go of this one thread
/// (never the server, never a neighbour), ends the run
/// `codex_pooled_interrupt_unconfirmed`, and gives up visibly so a person
/// decides to Continue. Nothing restarts it on its own.
#[allow(clippy::too_many_arguments)]
fn pooled_interrupt_unconfirmed(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    identity: &WatchdogIdentity,
    claimed_at: i64,
    target: &CurrentRecoveryTarget,
    attachment: &Arc<crate::backends::codex::pool::PooledAttachment>,
    owner: &(
        crate::agent_process::process::ProcessIdentity,
        crate::backends::codex::pool::AttachmentIdentity,
    ),
    evidence_deadline: std::time::Instant,
    now: i64,
) -> Result<ProviderWatchdogRecovery, String> {
    let stand_down = |db: Arc<LocalDb>| -> Result<ProviderWatchdogRecovery, String> {
        let reason = "codex_pooled_turn_settled_by_another_owner";
        finish_recovery(db, identity, claimed_at, reason, None, now)?;
        Ok(ProviderWatchdogRecovery::Recovered {
            reason: reason.to_string(),
            successor: None,
        })
    };
    match await_exact_terminal(
        orch,
        db.clone(),
        &identity.run_id,
        &target.cairn_turn_id,
        owner,
        evidence_deadline,
    )? {
        TerminalEvidence::OtherOwner => return stand_down(db),
        TerminalEvidence::None => {}
        TerminalEvidence::Exact(observed) => {
            if !recovery_claim_is_owned(db.clone(), identity, claimed_at)? {
                return Ok(ProviderWatchdogRecovery::LostClaim);
            }
            // The interrupt itself went unanswered; the turn's own settlement,
            // seen at `observed`, is the evidence it ended under it. The
            // continuation is the one an acknowledged interrupt takes: a
            // successor on the same thread (`AlreadyTerminal` would mean the
            // turn ended by itself and start none).
            return continue_after_exact_interrupt(
                orch,
                db,
                identity,
                claimed_at,
                target,
                cairn_models::interface::session::ExactTurnInterrupt::Acknowledged {
                    interrupt_response_at_ms: observed,
                    terminal_observed_at_ms: observed,
                },
                now,
            );
        }
    }
    if attachment.server().check_health() == crate::backends::codex::pool::Liveness::Lost {
        let reason = "codex_pooled_server_lost";
        record_lifecycle(
            db.clone(),
            identity,
            WatchdogLifecycleKind::TerminalizationFailed,
            Some(reason),
            Some(serde_json::json!({ "outcome": "server_loss_recovery_owns_the_turn" })),
            now,
        );
        finish_recovery(db, identity, claimed_at, reason, None, now)?;
        return Ok(ProviderWatchdogRecovery::Recovered {
            reason: reason.to_string(),
            successor: None,
        });
    }
    let reason = super::CODEX_POOLED_INTERRUPT_UNCONFIRMED_EXIT_REASON;
    // The claim, the target and the exact attachment are checked and the
    // thread let go under one hold of the launch lock, so nothing can take
    // the run between the check and the release.
    let launch_lock = orch.job_launch_lock(&target.job_id);
    let guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if !recovery_claim_is_owned(db.clone(), identity, claimed_at)? {
        return Ok(ProviderWatchdogRecovery::LostClaim);
    }
    let (registration, attachment_identity) = owner;
    if !orch.process_state.is_process_identity_current(registration)
        || orch
            .process_state
            .pooled_attachment(&identity.run_id)
            .is_none_or(|current| current.identity() != attachment_identity)
    {
        drop(guard);
        return stand_down(db);
    }
    match current_recovery_target(db.clone(), identity, claimed_at) {
        Ok(Some(current)) if current.cairn_turn_id == target.cairn_turn_id => {}
        Ok(_) => {
            let reason = "watchdog_target_no_longer_current";
            drop(guard);
            finish_recovery(db, identity, claimed_at, reason, None, now)?;
            return Ok(ProviderWatchdogRecovery::Recovered {
                reason: reason.to_string(),
                successor: None,
            });
        }
        Err(error) => {
            drop(guard);
            give_up_recovery(
                db,
                identity,
                claimed_at,
                "watchdog_target_validation_failed",
                Some(target),
                None,
                now,
            )?;
            return Err(error);
        }
    }
    // The exact attachment is let go here, under the lock that proved it is
    // still the run's: the thread is released once, by its owner. The run
    // is then ended outside the lock, because its finalization takes the
    // lock itself; its teardown finds the thread already released.
    attachment.release();
    drop(guard);
    if let Err(error) =
        kill_session_with_reason(orch, &identity.run_id, reason, TerminalPolicy::Keep)
    {
        give_up_recovery(
            db,
            identity,
            claimed_at,
            reason,
            Some(target),
            Some(&error),
            now,
        )?;
        return Err(error);
    }
    record_lifecycle(
        db.clone(),
        identity,
        WatchdogLifecycleKind::TerminalizationSucceeded,
        Some(reason),
        Some(serde_json::json!({ "outcome": "pooled_thread_released_awaiting_continue" })),
        now,
    );
    give_up_recovery(db, identity, claimed_at, reason, Some(target), None, now)?;
    Ok(ProviderWatchdogRecovery::PreservedUncertain {
        reason: reason.to_string(),
    })
}

/// Launch the successor turn that continues a recovered job, under the launch
/// lock its caller holds, and record it on the lease. `reason` names the
/// recovery; `failure_reason` is recorded if the launch fails.
#[allow(clippy::too_many_arguments)]
fn launch_recovery_successor(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    identity: &WatchdogIdentity,
    claimed_at: i64,
    target: &CurrentRecoveryTarget,
    reason: &str,
    failure_reason: &str,
    launch_guard: std::sync::MutexGuard<'_, ()>,
    now: i64,
) -> Result<ProviderWatchdogRecovery, String> {
    let recovery_reason = reason;
    if !recovery_claim_is_owned(db.clone(), identity, claimed_at)? {
        return Ok(ProviderWatchdogRecovery::LostClaim);
    }
    let successor_launch = continue_job_launch_locked_for_recovery(
        orch,
        &target.job_id,
        Some(ResumeContext {
            suppress_user_event: true,
            suppress_self_suspend_note: true,
            leave_goal_untouched: true,
            ..ResumeContext::default()
        }),
        launch_guard,
    );
    let successor_launch = match successor_launch {
        Ok(launch) => launch,
        Err(error) => {
            record_lifecycle(
                db.clone(),
                identity,
                WatchdogLifecycleKind::SuccessorFailed,
                Some(failure_reason),
                Some(serde_json::json!({ "error": error })),
                now,
            );
            give_up_recovery(
                db,
                identity,
                claimed_at,
                failure_reason,
                Some(target),
                Some(&error),
                now,
            )?;
            return Err(format!(
                "watchdog recovery of run {} failed to launch its successor: {error}",
                identity.run_id
            ));
        }
    };
    let (started, run, turn_id) = match successor_launch {
        RecoveryContinuation::Started { run, turn_id } => (true, run, turn_id),
        RecoveryContinuation::Queued { run, turn_id } => (false, run, turn_id),
    };
    let successor = (run.id, turn_id);
    if started {
        record_lifecycle(
            db.clone(),
            identity,
            WatchdogLifecycleKind::SuccessorStarted,
            Some(recovery_reason),
            Some(serde_json::json!({ "predecessor_turn_id": target.cairn_turn_id })),
            now,
        );
        finish_recovery(
            db,
            identity,
            claimed_at,
            recovery_reason,
            Some((&successor.0, &successor.1)),
            now,
        )?;
        return Ok(ProviderWatchdogRecovery::Recovered {
            reason: recovery_reason.to_string(),
            successor: Some(successor),
        });
    }
    let recorded = run_db_blocking({
        let db = db.clone();
        let identity = identity.clone();
        let successor = successor.clone();
        move || async move {
            record_pending_recovery_successor(
                &db,
                &identity,
                claimed_at,
                &successor.0,
                &successor.1,
            )
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    if !recorded {
        return Ok(ProviderWatchdogRecovery::LostClaim);
    }
    notify_watchdog_successor_started(db.clone(), &successor.0, &successor.1);
    if successor_is_started(orch, &successor) {
        Ok(ProviderWatchdogRecovery::Recovered {
            reason: recovery_reason.to_string(),
            successor: Some(successor),
        })
    } else {
        Ok(ProviderWatchdogRecovery::Queued {
            reason: recovery_reason.to_string(),
            successor,
        })
    }
}

/// End a claimed recovery whose turn is already over: nothing is interrupted or
/// killed and no successor budget is spent.
fn stand_down_stale_target(
    db: Arc<LocalDb>,
    identity: &WatchdogIdentity,
    claimed_at: i64,
    evidence: &'static str,
    claimed: &CurrentRecoveryTarget,
    current: &CurrentRecoveryTarget,
    now: i64,
) -> Result<ProviderWatchdogRecovery, String> {
    record_lifecycle(
        db.clone(),
        identity,
        WatchdogLifecycleKind::TerminalizationSucceeded,
        Some(TARGET_TURN_COMPLETED_REASON),
        Some(serde_json::json!({
            "evidence": evidence,
            "claimed_turn_id": claimed.cairn_turn_id,
            "current_turn_id": current.cairn_turn_id,
            "observed_turn_state": current.turn_state,
            "observed_job_status": current.job_status,
            "lease_turn_state": current.lease_turn_state,
            "outcome": "stale_target_noop"
        })),
        now,
    );
    finish_recovery(
        db,
        identity,
        claimed_at,
        TARGET_TURN_COMPLETED_REASON,
        None,
        now,
    )?;
    Ok(ProviderWatchdogRecovery::Recovered {
        reason: TARGET_TURN_COMPLETED_REASON.to_string(),
        successor: None,
    })
}

/// What the ledger alone says about a lease that names a Cairn turn (Claude,
/// Antigravity): that turn has ended, or it is no longer the job's head. Those
/// providers end the Cairn turn only when the provider ends its own, so
/// either fact means there is no live provider turn to interrupt. A Codex
/// lease names the provider's turn and is never judged here.
fn lease_turn_ended(
    identity: &WatchdogIdentity,
    target: &CurrentRecoveryTarget,
) -> Option<&'static str> {
    let state = target.lease_turn_state.as_deref()?;
    if identity.provider_turn_id != target.cairn_turn_id {
        return Some("lease_turn_not_head");
    }
    if !matches!(state, "pending" | "running") {
        return Some("lease_turn_settled");
    }
    None
}

/// What says the turn a recovery claimed is already over, read at the moment
/// the recovery would end its process; `None` when nothing does.
///
/// A lease naming a Cairn turn that has settled needs no process to testify
/// (see [`lease_turn_ended`]). Otherwise only a process this host holds can
/// testify about the turn it serves. With none, the kill that follows has
/// nothing to stop and is what finalizes the orphaned row, so it is still
/// owed. The provider's own answer outranks Cairn's turn row and warm state,
/// which are the fallback only when the provider cannot say.
fn watched_turn_end(
    orch: &Orchestrator,
    identity: &WatchdogIdentity,
    claimed: &CurrentRecoveryTarget,
    current: &CurrentRecoveryTarget,
) -> Option<&'static str> {
    if let Some(evidence) = lease_turn_ended(identity, current) {
        return Some(evidence);
    }
    if current.cairn_turn_id != claimed.cairn_turn_id {
        return Some("job_turn_advanced");
    }
    if orch.process_state.has_process(&identity.run_id) != Some(true) {
        return None;
    }
    match crate::backends::stdin::provider_serves_turn(
        &orch.process_state,
        &identity.run_id,
        &identity.provider_turn_id,
    ) {
        Some(false) => return Some("provider_turn_terminal_observed"),
        // The provider never ended the turn, whatever Cairn's rows say: a
        // settled Cairn turn or a warm run over it is a provider wedged
        // mid-turn, which is what the watchdog exists to end.
        Some(true) => return None,
        None => {}
    }
    if current.turn_state == "complete" {
        return Some("cairn_turn_complete");
    }
    if orch.process_state.is_warm(&identity.run_id) {
        return Some("run_warm_idle");
    }
    None
}

fn successor_is_started(orch: &Orchestrator, successor: &(String, String)) -> bool {
    orch.process_state.has_process(&successor.0) == Some(true)
        && orch
            .process_state
            .get_current_turn_id(&successor.0)
            .as_deref()
            == Some(successor.1.as_str())
}

/// Promotion is the authority for `SuccessorStarted`: durable enqueue alone is
/// not enough. A queued recovery leaves its successor coordinate on the lease,
/// and this hook completes that lease only after the process and turn exist.
pub(crate) fn notify_watchdog_successor_started(
    db: Arc<LocalDb>,
    successor_run_id: &str,
    successor_turn_id: &str,
) {
    let successor_run_id = successor_run_id.to_string();
    let successor_turn_id = successor_turn_id.to_string();
    let result = run_db_blocking(move || async move {
        let candidates = db
            .query_all(
                "SELECT run_id,session_id,provider_turn_id,generation,state,updated_at,
                        (SELECT exit_reason FROM runs r WHERE r.id=codex_watchdog_leases.run_id)
                 FROM codex_watchdog_leases
                 WHERE successor_run_id=?1 AND successor_turn_id=?2
                   AND state IN ('recovery_claimed','terminalized')",
                (successor_run_id.clone(), successor_turn_id.clone()),
                |row| {
                    Ok((
                        WatchdogIdentity {
                            run_id: row.text(0)?,
                            session_id: row.text(1)?,
                            provider_turn_id: row.text(2)?,
                            generation: row.text(3)?,
                        },
                        row.text(4)?,
                        row.i64(5)?,
                        row.opt_text(6)?,
                    ))
                },
            )
            .await
            .map_err(|error| error.to_string())?;
        for (identity, state, claimed_at, exit_reason) in candidates {
            let reason =
                if exit_reason.as_deref() == Some(crate::runs::outage::RUNNER_OUTAGE_RECOVERY) {
                    crate::runs::outage::RUNNER_OUTAGE_RECOVERY
                } else if state == "recovery_claimed" {
                    PROVIDER_SILENCE_RECOVERY_EXIT_REASON
                } else {
                    ALREADY_TERMINAL_RECONCILED_REASON
                };
            if state == "recovery_claimed"
                && !finish_watchdog_recovery(
                    &db,
                    &identity,
                    claimed_at,
                    true,
                    reason,
                    Some((&successor_run_id, &successor_turn_id)),
                    chrono::Utc::now().timestamp(),
                )
                .await
                .map_err(|error| error.to_string())?
            {
                continue;
            }
            append_watchdog_lifecycle(
                &db,
                NewWatchdogLifecycle {
                    id: uuid::Uuid::new_v4().to_string(),
                    identity,
                    kind: WatchdogLifecycleKind::SuccessorStarted,
                    phase: None,
                    reason: Some(reason.to_string()),
                    details: Some(serde_json::json!({ "source": "ordinary_admission_promotion" })),
                    successor_run_id: Some(successor_run_id.clone()),
                    successor_turn_id: Some(successor_turn_id.clone()),
                    created_at: chrono::Utc::now().timestamp(),
                },
            )
            .await
            .map_err(|error| error.to_string())?;
        }
        Ok::<(), String>(())
    });
    if let Err(error) = result {
        log::error!("failed to complete queued watchdog successor: {error}");
    }
}

fn owning_db_for_identity(
    orch: &Orchestrator,
    identity: &WatchdogIdentity,
) -> Result<Arc<LocalDb>, String> {
    run_db_blocking({
        let dbs = orch.db.clone();
        let run_id = identity.run_id.clone();
        move || async move {
            cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())
        }
    })
}

pub(super) fn current_recovery_target(
    db: Arc<LocalDb>,
    identity: &WatchdogIdentity,
    claimed_at: i64,
) -> Result<Option<CurrentRecoveryTarget>, String> {
    let identity = identity.clone();
    run_db_blocking(move || async move {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT s.job_id, j.current_turn_id, t.state, j.status, lt.state
                   FROM runs r
                   JOIN sessions s ON s.id = r.session_id
                   JOIN jobs j ON j.id = s.job_id
                   JOIN turns t ON t.id = j.current_turn_id
                   JOIN codex_watchdog_leases w
                     ON w.run_id = r.id AND w.session_id = s.id
                   LEFT JOIN turns lt ON lt.id = w.provider_turn_id
                  WHERE r.id = ?1 AND s.id = ?2
                    AND w.provider_turn_id = ?3 AND w.generation = ?4
                    AND w.state = 'recovery_claimed' AND w.updated_at = ?5
                    AND r.status IN ('starting', 'live')
                    AND s.status = 'open'
                    AND t.run_id = r.id AND t.session_id = s.id
                    AND (w.retry_cairn_turn_id IS NULL OR w.retry_cairn_turn_id = t.id)
                  LIMIT 1",
                        (
                            identity.run_id.as_str(),
                            identity.session_id.as_str(),
                            identity.provider_turn_id.as_str(),
                            identity.generation.as_str(),
                            claimed_at,
                        ),
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some(CurrentRecoveryTarget {
                        job_id: row.text(0)?,
                        cairn_turn_id: row.text(1)?,
                        turn_state: row.text(2)?,
                        job_status: row.text(3)?,
                        lease_turn_state: row.opt_text(4)?,
                    })),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

const MISSING_CALLBACK_KIND: &str = "tool_call_not_received";
const NEAR_CALLBACK_KIND: &str = "tool_call_near_bound";

pub async fn record_late_callback(
    db: &LocalDb,
    run_id: &str,
    tool: &str,
    id: &str,
    arrived_at: i64,
) -> cairn_core_base::storage::DbResult<()> {
    let args = (run_id.to_string(), tool.to_string(), id.to_string());
    let predicate = "kind IN ('tool_call_not_received', 'tool_call_near_bound')
        AND json_extract(detail_json, '$.run_id') = ?1
        AND json_extract(detail_json, '$.call.tool') = ?2
        AND json_extract(detail_json, '$.call.tool_use_id') = ?3
        AND json_extract(detail_json, '$.arrived_late_after_s') IS NULL";
    if db
        .query_opt(
            format!("SELECT 1 FROM runner_events WHERE {predicate} LIMIT 1"),
            args.clone(),
            |_| Ok(()),
        )
        .await?
        .is_some()
    {
        db.execute(
            format!("UPDATE runner_events SET detail_json = json_set(detail_json, '$.arrived_late_after_s',
                       max(0, ?4 - json_extract(detail_json, '$.call.eligible_since')))
                     WHERE {predicate}"),
            (args.0, args.1, args.2, arrived_at),
        ).await?;
    }
    Ok(())
}

pub(crate) fn sweep_missing_callbacks(orch: &Orchestrator) {
    for run_id in orch.process_state.run_ids() {
        if let Err(error) = detect_missing_callback(orch, &run_id, chrono::Utc::now().timestamp()) {
            log::warn!("Missing callback observation for {run_id}: {error}");
        }
    }
}

pub(super) fn detect_missing_callback(
    orch: &Orchestrator,
    run_id: &str,
    now: i64,
) -> Result<(), String> {
    use cairn_session::agent_process::{
        host_calls::CALLBACK_ARRIVAL_BOUND_SECS, process::CallbackArrival,
    };
    let Some(turn_id) = orch.process_state.get_current_turn_id(run_id) else {
        return Ok(());
    };
    if !orch
        .process_state
        .can_detect_missing_callback(run_id, &turn_id)
    {
        return Ok(());
    }
    let (db, candidate) = run_db_blocking(|| async {
        let db = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
            .await
            .map_err(|error| error.to_string())?;
        let candidate = super::unanswered_calls::missing_callback(orch, &db, run_id, &turn_id, now)
            .await
            .map_err(|error| error.to_string())?;
        Ok((db, candidate))
    })?;
    let Some(call) = candidate else {
        return Ok(());
    };
    let Some(job_id) = run_db_blocking(|| async {
        db.query_opt(
            "SELECT job_id FROM runs WHERE id = ?1",
            (run_id.to_string(),),
            |row| row.opt_text(0),
        )
        .await
        .map(Option::flatten)
        .map_err(|error| error.to_string())
    })?
    else {
        return Ok(());
    };
    let lock = orch.job_launch_lock(&job_id);
    let Ok(guard) = lock.try_lock() else {
        return Ok(());
    };
    let (kind, outcome) = if call.waited_seconds >= CALLBACK_ARRIVAL_BOUND_SECS {
        (MISSING_CALLBACK_KIND, "detected")
    } else {
        (NEAR_CALLBACK_KIND, "near_bound")
    };
    if orch
        .process_state
        .callback_arrival(run_id, &turn_id, call.tool, &call.tool_use_id)
        != CallbackArrival::NotObserved
    {
        return Ok(());
    }
    let event_id = uuid::Uuid::now_v7().to_string();
    let saved =
        run_db_blocking(|| async {
            db.execute(
            "INSERT INTO runner_events(id, runner_incarnation, kind, occurred_at_ms, detail_json)
             SELECT ?1, ?2, ?3, ?4, ?5
             WHERE EXISTS (
               SELECT 1 FROM jobs j JOIN turns t ON t.id = j.current_turn_id
               JOIN runs r ON r.id = t.run_id
               WHERE j.id = ?9 AND t.id = ?7 AND r.id = ?6
                 AND r.status = 'live' AND t.state = 'running'
             ) AND NOT EXISTS (
               SELECT 1 FROM runner_events WHERE kind = ?3
               AND json_extract(detail_json, '$.run_id') = ?6
               AND json_extract(detail_json, '$.turn_id') = ?7
               AND json_extract(detail_json, '$.call.tool_use_id') = ?8
             )",
            cairn_db::turso::params![
                event_id.as_str(), orch.fleet.runner_incarnation().unwrap_or("embedded"),
                kind, now * 1000, serde_json::json!({
                    "job_id": job_id, "run_id": run_id, "turn_id": turn_id,
                    "call": call, "outcome": outcome,
                }).to_string(),
                run_id, turn_id.as_str(), call.tool_use_id.as_str(), job_id.as_str(),
            ],
        ).await.map_err(|error| error.to_string())
        })?;
    drop(guard);
    if saved == 0 {
        return Ok(());
    }
    // Ingress may have checked for a row just before we inserted it.
    if let CallbackArrival::Received(at) =
        orch.process_state
            .callback_arrival(run_id, &turn_id, call.tool, &call.tool_use_id)
    {
        run_db_blocking(|| async {
            record_late_callback(&db, run_id, call.tool, &call.tool_use_id, at)
                .await
                .map_err(|error| error.to_string())
        })?;
        return Ok(());
    }
    if kind == MISSING_CALLBACK_KIND {
        let orch = orch.clone();
        let db = db.clone();
        cairn_common::task::spawn(async move {
            if let Err(error) = notify_missing_callback(&orch, &db, &job_id, &event_id, &call).await
            {
                log::warn!("Missing callback notice for {job_id}: {error}");
            }
        });
    }
    Ok(())
}

async fn notify_missing_callback(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    event_id: &str,
    call: &super::unanswered_calls::MissingCallback,
) -> Result<(), String> {
    use crate::messages::{delivery, reporters::TOOL_CALLBACK_WATCHDOG};
    let owner = db
        .query_opt(
            "SELECT j.parent_job_id, COALESCE(j.thread_id, i.parent_thread_id)
         FROM jobs j LEFT JOIN issues i ON i.id = j.issue_id WHERE j.id = ?1",
            (job_id.to_string(),),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((parent, thread)) = owner else {
        return Ok(());
    };
    let node = delivery::node_uri_for_job(db, job_id)
        .await
        .unwrap_or_else(|| job_id.to_string());
    let message = format!(
        "{node} has waited {} seconds on a `{}` call Cairn has no record of receiving. The call may be lost or merely unrecorded. You can interrupt or stop the node, or send it a message. Check what happened before retrying.",
        call.waited_seconds, call.tool,
    );
    let reporter = TOOL_CALLBACK_WATCHDOG;
    if let Some(parent) = parent {
        delivery::queue_system_direct_once_to_job(
            orch,
            &parent,
            &message,
            reporter.urgency,
            event_id,
        )
    } else if let Some(thread) = thread {
        delivery::append_thread_message(
            orch,
            db,
            &thread,
            delivery::ThreadSender::System {
                name: reporter.name,
                uri: reporter.uri,
            },
            &message,
            reporter.urgency,
        )
        .await
        .map(|_| ())
    } else {
        log::warn!("{message}");
        Ok(())
    }
}

/// The lease `w`, on a run of job `j`, by which
/// [`sweep_stranded_watchdog_jobs`] owns `j`: `j`'s latest lease, terminalized
/// as a reconciliation of an already-ended turn or as a runner outage, on
/// `j`'s open current session, with no successor recorded.
///
/// The lease's own successor field is what says the reconciliation has
/// already been continued. It replaces `needs_fresh_session`, which a
/// successor consumed by rotating, so the flag disarmed the sweep only as a
/// side effect of replacing a native conversation (CAIRN-4618).
///
/// Named because it has a second reader: the re-derivation of jobs that read
/// `running` with nothing behind them
/// (`runs::queries::RUNNING_WITH_NOTHING_BEHIND_SQL`) leaves exactly these
/// jobs to this sweep, which selects a job only while it reads `running`.
pub(crate) const STRANDED_WATCHDOG_LEASE_SQL: &str = "w.state = 'terminalized'
       AND w.terminal_reason IN ('provider_silence_already_terminal_reconciled',
                                 'runner_outage_recovery')
       AND w.successor_run_id IS NULL
       AND j.current_session_id = w.session_id
       AND EXISTS (SELECT 1 FROM sessions current_session
                    WHERE current_session.id = j.current_session_id
                      AND current_session.status = 'open')
       AND w.rowid = (SELECT latest.rowid FROM codex_watchdog_leases latest
                        JOIN runs latest_run ON latest_run.id = latest.run_id
                       WHERE latest_run.job_id = j.id
                       ORDER BY latest.updated_at DESC LIMIT 1)";

pub(crate) fn sweep_stranded_watchdog_jobs(orch: &Orchestrator) -> usize {
    const STRANDED_GRACE_SECS: i64 = 120;
    static CANDIDATES_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        format!(
            "SELECT j.id, w.run_id, w.session_id, w.provider_turn_id, w.generation,
                    w.terminal_reason
               FROM jobs j
               JOIN runs r ON r.job_id = j.id
               JOIN codex_watchdog_leases w ON w.run_id = r.id
              WHERE j.status IN ('blocked', 'running')
                AND {STRANDED_WATCHDOG_LEASE_SQL}
                AND j.updated_at <= ?1
                AND NOT EXISTS (
                  SELECT 1 FROM runs live
                  WHERE live.job_id = j.id AND live.status IN ('starting', 'live')
                )"
        )
    });
    let db = orch.db.local.clone();
    let now = chrono::Utc::now().timestamp();
    let candidates = match run_db_blocking({
        let db = db.clone();
        move || async move {
            db.query_all(
                CANDIDATES_SQL.as_str(),
                (now.saturating_sub(STRANDED_GRACE_SECS),),
                |row| {
                    Ok((
                        row.text(0)?,
                        WatchdogIdentity {
                            run_id: row.text(1)?,
                            session_id: row.text(2)?,
                            provider_turn_id: row.text(3)?,
                            generation: row.text(4)?,
                        },
                        row.text(5)?,
                    ))
                },
            )
            .await
            .map_err(|error| error.to_string())
        }
    }) {
        Ok(candidates) => candidates,
        Err(error) => {
            log::error!("stranded watchdog sweep failed to load candidates: {error}");
            return 0;
        }
    };

    let mut recovered = 0;
    for (job_id, identity, terminal_reason) in candidates {
        let launch_lock = orch.job_launch_lock(&job_id);
        let guard = match launch_lock.try_lock() {
            Ok(guard) => guard,
            Err(std::sync::TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => continue,
        };
        if has_pending_resume_trigger(db.clone(), &job_id).unwrap_or(true) {
            continue;
        }
        let outage = terminal_reason == crate::runs::outage::RUNNER_OUTAGE_RECOVERY;
        let reservation = if outage {
            SuccessorReservation::Reserved
        } else {
            reserve_recovery_successor(db.clone(), &identity, &job_id, now)
        };
        if reservation != SuccessorReservation::Reserved {
            let (reason, details) = match reservation {
                SuccessorReservation::BudgetExhausted => (
                    "stranded_recovery_budget_exhausted",
                    serde_json::json!({ "source": "periodic_sweep" }),
                ),
                SuccessorReservation::Undetermined(error) => (
                    "stranded_recovery_reservation_failed",
                    serde_json::json!({ "source": "periodic_sweep", "error": error }),
                ),
                SuccessorReservation::Reserved => unreachable!(),
            };
            record_lifecycle(
                db.clone(),
                &identity,
                WatchdogLifecycleKind::SuccessorFailed,
                Some(reason),
                Some(details),
                now,
            );
            continue;
        }
        match continue_job_launch_locked_for_recovery(
            orch,
            &job_id,
            Some(ResumeContext {
                suppress_user_event: true,
                suppress_self_suspend_note: true,
                leave_goal_untouched: true,
                ..ResumeContext::default()
            }),
            guard,
        ) {
            Ok(launch) => {
                let (started, run, successor_turn_id) = match launch {
                    RecoveryContinuation::Started { run, turn_id } => (true, run, turn_id),
                    RecoveryContinuation::Queued { run, turn_id } => (false, run, turn_id),
                };
                record_successor_on_lease(
                    db.clone(),
                    &identity,
                    &run.id,
                    Some(&successor_turn_id),
                    now,
                );
                if started {
                    record_lifecycle(
                        db.clone(),
                        &identity,
                        WatchdogLifecycleKind::SuccessorStarted,
                        Some(if outage {
                            crate::runs::outage::RUNNER_OUTAGE_RECOVERY
                        } else {
                            "stranded_watchdog_recovery"
                        }),
                        Some(serde_json::json!({
                            "source": "periodic_sweep",
                            "successor_run_id": run.id
                        })),
                        now,
                    );
                    recovered += 1;
                }
            }
            Err(error) => {
                record_lifecycle(
                    db.clone(),
                    &identity,
                    WatchdogLifecycleKind::SuccessorFailed,
                    Some(if outage {
                        crate::runs::outage::RUNNER_OUTAGE_RECOVERY
                    } else {
                        "stranded_watchdog_successor_failed"
                    }),
                    Some(serde_json::json!({ "error": error, "source": "periodic_sweep" })),
                    now,
                );
            }
        }
    }
    recovered
}

/// Hand every recovery claim whose claimant died with an earlier runner to the
/// restart resume, and return how many were handed over.
///
/// A recovery claims its lease, interrupts the turn, and then decides what
/// follows the cut. A runner restart in between kills the recovery, and boot
/// finalizes its run, so the claim is left on a turn nobody will continue: the
/// projection reads the claimed cut as live work, the restart resume does not
/// select a truncated turn, and the periodic reconciler, once the claim is 300
/// seconds old, finds no live run and releases it, which settles the job on a
/// turn cut off mid-work (completing a node whose output was written, and
/// advancing its DAG).
///
/// The claim is where the knowledge lives, so the lease decides and the
/// restart resume continues. A claim qualifies when it was taken before
/// `boot_at` (the claim's time is the lease's `updated_at`, so its claimant
/// was a process that no longer exists), no successor is recorded, its job's
/// head is a turn on the lease's run and session that ended
/// `interrupted`/`watchdog_recovery`, and nothing runs the job. The head is
/// matched on the run and session, as the status projection matches a held
/// claim, because a Codex lease names the provider's turn rather than Cairn's. Under the job's launch lock it is re-read, then terminalized with
/// `recovery_claimant_restarted` by the ledger's compare-and-set, and recorded
/// on the lifecycle.
///
/// Nothing is recomputed here. The re-derivation that follows at boot, and
/// the unowned-running sweep every pass, find the job reading `running` with
/// nothing behind it and re-derive it, and the projection then reads the cut
/// as a restart cut (Pending or Idle), which the restart resume selects. No
/// watchdog successor budget is reserved: the restart resume's own bound
/// limits the continuation.
///
/// Left as they are: a claim taken during this boot (its recovery may still be
/// running, and the 300-second reconciler covers one that died), a claim with a
/// queued successor (admission completes it when it promotes the successor), a
/// claim whose turn the boot settled `host_restart` (the restart resume owns
/// it already).
///
/// This host's private database only, the same scope as the restart resume.
pub(crate) fn hand_over_dead_recovery_claims(orch: &Orchestrator, boot_at: i64, now: i64) -> usize {
    let db = orch.db.local.clone();
    let candidates = match dead_recovery_claims(db.clone(), boot_at, None) {
        Ok(candidates) => candidates,
        Err(error) => {
            log::error!("could not read recovery claims left by an earlier runner: {error}");
            return 0;
        }
    };
    let mut handed_over = 0;
    for claim in candidates {
        match hand_over_dead_recovery_claim(orch, db.clone(), &claim, boot_at, now) {
            Ok(true) => handed_over += 1,
            Ok(false) => {}
            Err(error) => log::warn!(
                "could not hand job {}'s watchdog claim to the restart resume: {error}",
                &claim.job_id[..claim.job_id.len().min(8)]
            ),
        }
    }
    if handed_over > 0 {
        log::info!("Watchdog claims handed to restart resume: {handed_over}");
    }
    handed_over
}

/// Hand one qualifying claim over under its job's launch lock, and record it
/// on the lifecycle. `Ok(false)` when it no longer qualifies.
fn hand_over_dead_recovery_claim(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    claim: &DeadRecoveryClaim,
    boot_at: i64,
    now: i64,
) -> Result<bool, String> {
    let launch_lock = orch.job_launch_lock(&claim.job_id);
    let _guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if !hand_over_dead_recovery_claim_locked(db.clone(), claim, boot_at, now)? {
        return Ok(false);
    }
    record_lifecycle(
        db,
        &claim.identity,
        WatchdogLifecycleKind::TerminalizationSucceeded,
        Some(cairn_db::watchdog_handover::RECOVERY_CLAIMANT_RESTARTED),
        Some(serde_json::json!({
            "claimed_at": claim.claimed_at,
            "boot_at": boot_at,
            "cut_turn_id": claim.cut_turn_id,
            "continued_by": "restart_resume",
        })),
        now,
    );
    Ok(true)
}

/// Whether a recovery about to claim `identity` on `db` must not, because the
/// lease is a claim an earlier runner's recovery left, which belongs to the
/// restart resume. Such a claim is handed over here, so the reclaim boundary
/// enforces the handover itself: a handover pass that failed or never ran is
/// retried by the next pass, and never lost to a reclaim that would overwrite
/// the claim time, the only proof its claimant died. An error here stands the
/// recovery down too, for the same reason.
///
/// This host's private database only, as for the handover pass.
fn defer_to_restart_resume(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    identity: &WatchdogIdentity,
    now: i64,
) -> bool {
    if !Arc::ptr_eq(db, &orch.db.local) {
        return false;
    }
    let outcome =
        dead_recovery_claims(db.clone(), orch.boot_at, Some(identity.clone())).and_then(|claims| {
            match claims.into_iter().next() {
                Some(claim) => {
                    hand_over_dead_recovery_claim(orch, db.clone(), &claim, orch.boot_at, now)
                        .map(|_| true)
                }
                None => Ok(false),
            }
        });
    match outcome {
        Ok(deferred) => deferred,
        Err(error) => {
            log::warn!(
                "watchdog recovery of run {} stands down: could not tell whether its claim \
                 belongs to the restart resume: {error}",
                identity.run_id
            );
            true
        }
    }
}

/// A recovery claim [`hand_over_dead_recovery_claims`] hands over.
struct DeadRecoveryClaim {
    job_id: String,
    identity: WatchdogIdentity,
    claimed_at: i64,
    /// The Cairn turn the claim's recovery cut, the job's head.
    cut_turn_id: String,
}

/// Every claim [`hand_over_dead_recovery_claims`] qualifies, or, with `only`,
/// that one lease if it still qualifies.
fn dead_recovery_claims(
    db: Arc<LocalDb>,
    boot_at: i64,
    only: Option<WatchdogIdentity>,
) -> Result<Vec<DeadRecoveryClaim>, String> {
    const SQL: &str = "SELECT j.id, w.run_id, w.session_id, w.provider_turn_id, w.generation,
                              w.updated_at, t.id
                         FROM codex_watchdog_leases w
                         JOIN turns t ON t.run_id = w.run_id AND t.session_id = w.session_id
                         JOIN jobs j ON j.id = t.job_id AND j.current_turn_id = t.id
                                    AND j.current_session_id = w.session_id
                        WHERE w.state = 'recovery_claimed' AND w.updated_at < ?1
                          AND w.successor_run_id IS NULL
                          AND t.state = 'interrupted' AND t.end_reason = 'watchdog_recovery'
                          AND NOT EXISTS (SELECT 1 FROM runs live
                                           WHERE live.job_id = j.id
                                             AND live.status IN ('starting', 'live'))
                          AND (?2 IS NULL OR (w.run_id = ?2 AND w.session_id = ?3
                                              AND w.provider_turn_id = ?4
                                              AND w.generation = ?5))
                        ORDER BY w.updated_at, w.run_id";
    run_db_blocking(move || async move {
        let only = only.as_ref();
        db.query_all(
            SQL,
            (
                boot_at,
                only.map(|identity| identity.run_id.clone()),
                only.map(|identity| identity.session_id.clone()),
                only.map(|identity| identity.provider_turn_id.clone()),
                only.map(|identity| identity.generation.clone()),
            ),
            |row| {
                Ok(DeadRecoveryClaim {
                    job_id: row.text(0)?,
                    identity: WatchdogIdentity {
                        run_id: row.text(1)?,
                        session_id: row.text(2)?,
                        provider_turn_id: row.text(3)?,
                        generation: row.text(4)?,
                    },
                    claimed_at: row.i64(5)?,
                    cut_turn_id: row.text(6)?,
                })
            },
        )
        .await
        .map_err(|error| error.to_string())
    })
}

/// Under the job's launch lock: re-read that `claim` still qualifies (a launch
/// that reached the job since selection has moved its head or started a run),
/// then hand it over through the ledger's compare-and-set.
fn hand_over_dead_recovery_claim_locked(
    db: Arc<LocalDb>,
    claim: &DeadRecoveryClaim,
    boot_at: i64,
    now: i64,
) -> Result<bool, String> {
    if dead_recovery_claims(db.clone(), boot_at, Some(claim.identity.clone()))?.is_empty() {
        return Ok(false);
    }
    let identity = claim.identity.clone();
    let claimed_at = claim.claimed_at;
    run_db_blocking(move || async move {
        crate::runs::watchdog_ledger::hand_over_dead_recovery_claim(
            &db, &identity, claimed_at, boot_at, now,
        )
        .await
        .map_err(|error| error.to_string())
    })
}

/// Record a recovery that worked: its lease is `terminalized`.
fn finish_recovery(
    db: Arc<LocalDb>,
    identity: &WatchdogIdentity,
    claimed_at: i64,
    reason: &str,
    successor: Option<(&str, &str)>,
    now: i64,
) -> Result<(), String> {
    let identity = identity.clone();
    let reason = reason.to_string();
    let successor = successor.map(|(run, turn)| (run.to_string(), turn.to_string()));
    let changed = run_db_blocking(move || async move {
        finish_watchdog_recovery(
            &db,
            &identity,
            claimed_at,
            true,
            &reason,
            successor
                .as_ref()
                .map(|ids| (ids.0.as_str(), ids.1.as_str())),
            now,
        )
        .await
        .map_err(|e| e.to_string())
    })?;
    if changed {
        Ok(())
    } else {
        Err("watchdog recovery outcome lost its durable claim".to_string())
    }
}

/// Record a recovery that gave up: its lease is `recovery_failed`, and the
/// node is told in the same transaction, so the ledger and the node's
/// transcript never disagree about it ([`super::watchdog_notice`]). `target`
/// is the Cairn turn recovery resolved under its claim, when it got that far;
/// `detail` is the error behind `reason`, when there is one worth reading.
fn give_up_recovery(
    db: Arc<LocalDb>,
    identity: &WatchdogIdentity,
    claimed_at: i64,
    reason: &str,
    target: Option<&CurrentRecoveryTarget>,
    detail: Option<&str>,
    now: i64,
) -> Result<(), String> {
    let identity = identity.clone();
    let reason = reason.to_string();
    let target_turn = target.map(|target| target.cairn_turn_id.clone());
    let detail = detail.map(str::to_string);
    let changed = run_db_blocking(move || async move {
        db.write(|conn| {
            let identity = identity.clone();
            let reason = reason.clone();
            let target_turn = target_turn.clone();
            let detail = detail.clone();
            Box::pin(async move {
                if !finish_watchdog_recovery_conn(
                    conn, &identity, claimed_at, false, &reason, None, now,
                )
                .await?
                {
                    return Ok(false);
                }
                super::watchdog_notice::announce_recovery_gave_up_conn(
                    conn,
                    &identity,
                    target_turn.as_deref(),
                    &reason,
                    detail.as_deref(),
                )
                .await?;
                Ok(true)
            })
        })
        .await
        .map_err(|e| e.to_string())
    })?;
    if changed {
        Ok(())
    } else {
        Err("watchdog recovery outcome lost its durable claim".to_string())
    }
}

fn record_lifecycle(
    db: Arc<LocalDb>,
    identity: &WatchdogIdentity,
    kind: WatchdogLifecycleKind,
    reason: Option<&str>,
    details: Option<serde_json::Value>,
    now: i64,
) {
    let event = NewWatchdogLifecycle {
        id: uuid::Uuid::new_v4().to_string(),
        identity: identity.clone(),
        kind,
        phase: None,
        reason: reason.map(str::to_string),
        details,
        successor_run_id: None,
        successor_turn_id: None,
        created_at: now,
    };
    if let Err(error) = run_db_blocking(move || async move {
        append_watchdog_lifecycle(&db, event)
            .await
            .map_err(|e| e.to_string())
    }) {
        log::error!("failed to append provider watchdog recovery lifecycle: {error}");
    }
}

/// The interrupt the watchdog sends when it ends one exact turn in `phase`.
fn watchdog_interrupt_cause(
    phase: WatchdogPhase,
) -> cairn_models::interface::session::InterruptCause {
    use cairn_models::interface::session::InterruptCause;
    match phase {
        WatchdogPhase::PostToolContinuation => InterruptCause::WatchdogPostTool,
        WatchdogPhase::ProviderProgress => InterruptCause::WatchdogProviderSilence,
        WatchdogPhase::ToolOutstanding => InterruptCause::WatchdogToolOutstanding,
    }
}
