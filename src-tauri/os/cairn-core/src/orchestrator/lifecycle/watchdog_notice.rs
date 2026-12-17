//! What watchdog recovery says when it gives up on a turn.
//!
//! Recovery that works is quiet: a successor turn, a re-armed provider goal or
//! a turn that turned out to have ended by itself needs no one's attention. A
//! recovery that gives up (its lease ends `recovery_failed`) leaves a turn that
//! nothing will continue, and two parties are owed a sentence about it:
//!
//! - **the node**, in its own transcript, as a passive system direct written in
//!   the same transaction that records the give-up. It is read at the node's
//!   next turn and never starts one, so it cannot relaunch a finished job.
//! - **its filer** (the parent node of a delegated task, or the coordinator of
//!   the node's issue), once, at steering urgency. The filer is told after the
//!   job has settled on the cut turn, so the notice can say what the node now
//!   is. Each notice has a `watchdog_give_up_notices` row, written with it,
//!   naming the lease that gave up. The recovery that gave up marks that row
//!   ready after its own release settlement (or on finding nothing to settle),
//!   then delivers it in a separate write. The filer is never told a status
//!   that was not settled, and delivery recomputes nothing. The periodic sweep
//!   (`sweep_give_up_notices`) owns whatever that recovery did not finish: it
//!   runs the same release settlement for a give-up left unready (a restart, a
//!   failed settlement), and retries ready notices from the last day without
//!   their filer counterpart, so a filer that cannot be addressed yet (no run)
//!   is told once it can be. The filer's message row is its own exactly-once record, so
//!   dismissing the notification does not re-arm it.
//!
//! Both are keyed on the Cairn turn the give-up left behind. A Claude or
//! Antigravity lease names that turn directly (`provider_turn_id` is
//! `turns.id`); a Codex lease names Codex's own turn, so the turn comes from
//! the target recovery resolved under its claim. A give-up before any target
//! resolved names no turn, and is keyed on the lease instead.
//!
//! A turn that already ended by itself (complete, yielded, failed) is not a
//! give-up whatever the ledger says, and gets no notice: a lease left armed
//! after its turn completed and claimed after a restart is that shape.

use cairn_db::turso::params;

use crate::messages::delivery::{
    insert_system_direct_push_once_conn, system_direct_once_message_id,
};
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use crate::runs::watchdog_ledger::WatchdogIdentity;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt, TrackedConnection};

const NODE_KEY_PREFIX: &str = "watchdog-gave-up:node:";
const FILER_KEY_PREFIX: &str = "watchdog-gave-up:filer:";

/// How long a node notice keeps its filer's notice owed. Long enough to
/// outlast a filer thread with no run yet; bounded so a node with no filer at
/// all is not looked at forever.
const OWED_FILER_WINDOW_SECS: i64 = 24 * 60 * 60;

/// Where the turn a give-up left behind stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Standing {
    /// The watchdog cut it off at `at` (`interrupted` by the recovery), after
    /// `silent` seconds of provider silence when its lease recorded them, and
    /// nothing continues it.
    Cut { at: i64, silent: Option<i64> },
    /// It still reads live; its provider has been silent since `since`.
    LeftAsIs { since: i64 },
}

struct GaveUpTurn {
    job_id: String,
    /// The idempotency key's tail: the Cairn turn id, or the lease identity
    /// when no turn is known.
    key: String,
    standing: Standing,
}

/// A recovery reason in words, for a reader who has never seen the ledger.
fn reason_in_words(reason: &str, detail: Option<&str>) -> String {
    let words = match reason {
        "provider_silence_recovery_budget_exhausted" => format!(
            "its recovery budget of {} successor turns in {} minutes was already spent",
            super::watchdog_recovery::RECOVERY_SUCCESSOR_BUDGET,
            super::watchdog_recovery::RECOVERY_SUCCESSOR_WINDOW_SECS / 60
        ),
        "provider_silence_recovery_reservation_failed" => {
            "a successor turn could not be reserved".to_string()
        }
        "provider_silence_successor_failed" | "post_tool_interrupt_successor_failed" => {
            "the successor turn failed to launch".to_string()
        }
        "post_tool_interrupt_settlement_pending" => {
            "the interrupted turn did not settle in time for a successor to start safely"
                .to_string()
        }
        "provider_silence_terminalization_failed" => {
            "the silent provider process could not be ended".to_string()
        }
        crate::runs::outage::RUNNER_OUTAGE_RECOVERY => {
            "recovery after the runner's outage could not finish".to_string()
        }
        "watchdog_target_validation_failed" => {
            "the turn's state could not be read to decide what to do".to_string()
        }
        other => format!("`{other}`"),
    };
    match detail {
        Some(detail) => format!("{words}: {detail}"),
        None => words,
    }
}

fn stamp(timestamp: i64) -> String {
    crate::clock::stamp(timestamp).unwrap_or_else(|| "an unrecorded time".to_string())
}

/// The sentence the node reads.
fn node_sentence(standing: Standing, reason: &str, detail: Option<&str>) -> String {
    let why = reason_in_words(reason, detail);
    match standing {
        Standing::Cut { at, silent } => format!(
            "The provider went silent on this turn and the watchdog cut it off at {}{}; recovery \
             did not continue it ({why}), so whatever the turn was doing when it was cut was \
             not finished.",
            stamp(at),
            crate::messages::cut_turn::seconds_of_silence(silent.as_slice())
        ),
        Standing::LeftAsIs { since } => format!(
            "The provider has been silent on this turn since {}; the watchdog's recovery gave up \
             ({why}) and left the turn as it is.",
            stamp(since)
        ),
    }
}

/// The message the filer reads: the node, what it now is, and its sentence.
fn filer_message(node_uri: &str, status: &str, node_sentence: &str) -> String {
    format!(
        "Watchdog recovery gave up on a turn of `{node_uri}`, which is now `{status}`.\n\n\
         {node_sentence}"
    )
}

async fn latest_run_conn(conn: &TrackedConnection, job_id: &str) -> DbResult<Option<String>> {
    cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, id DESC LIMIT 1",
        params![job_id],
    )
    .await
}

/// The Cairn turn `turn_id` on the lease's run, judged: `None` when it ended
/// by itself, `Some(None)` when there is no such turn on the run.
async fn judge_turn(
    conn: &TrackedConnection,
    identity: &WatchdogIdentity,
    turn_id: &str,
) -> DbResult<Option<Option<GaveUpTurn>>> {
    let mut rows = conn
        .query(
            "SELECT job_id, state, end_reason, COALESCE(ended_at, updated_at)
               FROM turns WHERE id = ?1 AND run_id = ?2",
            params![turn_id, identity.run_id.as_str()],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(Some(None));
    };
    let (job_id, state, end_reason, moved_at) =
        (row.text(0)?, row.text(1)?, row.opt_text(2)?, row.i64(3)?);
    drop(rows);
    let standing = match (state.as_str(), end_reason.as_deref()) {
        (
            "interrupted",
            Some("watchdog_recovery" | crate::runs::outage::RUNNER_OUTAGE_RECOVERY),
        ) => {
            let progress = last_provider_progress(conn, identity).await?;
            Standing::Cut {
                at: moved_at,
                silent: (progress > 0 && moved_at >= progress).then(|| moved_at - progress),
            }
        }
        ("pending" | "running", _) => Standing::LeftAsIs {
            since: last_provider_progress(conn, identity).await?,
        },
        _ => return Ok(None),
    };
    Ok(Some(Some(GaveUpTurn {
        job_id,
        key: turn_id.to_string(),
        standing,
    })))
}

async fn last_provider_progress(
    conn: &TrackedConnection,
    identity: &WatchdogIdentity,
) -> DbResult<i64> {
    let mut rows = conn
        .query(
            "SELECT last_provider_progress_at FROM codex_watchdog_leases
              WHERE run_id = ?1 AND session_id = ?2 AND provider_turn_id = ?3
                AND generation = ?4",
            params![
                identity.run_id.as_str(),
                identity.session_id.as_str(),
                identity.provider_turn_id.as_str(),
                identity.generation.as_str()
            ],
        )
        .await?;
    match rows.next().await? {
        Some(row) => row.i64(0),
        None => Ok(0),
    }
}

/// The turn a give-up left behind and the node it belongs to; `None` when the
/// turn ended by itself, or nothing on the lease leads to a job.
async fn gave_up_turn(
    conn: &TrackedConnection,
    identity: &WatchdogIdentity,
    target_turn_id: Option<&str>,
) -> DbResult<Option<GaveUpTurn>> {
    for turn_id in std::iter::once(identity.provider_turn_id.as_str()).chain(target_turn_id) {
        match judge_turn(conn, identity, turn_id).await? {
            None => return Ok(None),
            Some(Some(turn)) => return Ok(Some(turn)),
            Some(None) => {}
        }
    }
    let Some(job_id) = cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT job_id FROM runs WHERE id = ?1",
        params![identity.run_id.as_str()],
    )
    .await?
    else {
        return Ok(None);
    };
    Ok(Some(GaveUpTurn {
        job_id,
        key: format!(
            "{}:{}:{}",
            identity.run_id, identity.provider_turn_id, identity.generation
        ),
        standing: Standing::LeftAsIs {
            since: last_provider_progress(conn, identity).await?,
        },
    }))
}

/// Tell the node, in the transaction that records the give-up, that recovery
/// gave up on its turn. `target_turn_id` is the Cairn turn recovery resolved
/// under its claim, when it got that far. Returns whether a notice was written.
pub(super) async fn announce_recovery_gave_up_conn(
    conn: &TrackedConnection,
    identity: &WatchdogIdentity,
    target_turn_id: Option<&str>,
    reason: &str,
    detail: Option<&str>,
) -> DbResult<bool> {
    let Some(turn) = gave_up_turn(conn, identity, target_turn_id).await? else {
        return Ok(false);
    };
    let run = latest_run_conn(conn, &turn.job_id).await?;
    let (notice_id, _, inserted) = insert_system_direct_push_once_conn(
        conn,
        &turn.job_id,
        run.as_deref(),
        &node_sentence(turn.standing, reason, detail),
        DeliveryUrgency::Passive,
        &format!("{NODE_KEY_PREFIX}{}", turn.key),
    )
    .await?;
    if inserted {
        conn.execute(
            "INSERT OR IGNORE INTO watchdog_give_up_notices
               (notice_id, run_id, session_id, provider_turn_id, generation, job_id, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                notice_id.as_str(),
                identity.run_id.as_str(),
                identity.session_id.as_str(),
                identity.provider_turn_id.as_str(),
                identity.generation.as_str(),
                turn.job_id.as_str(),
                chrono::Utc::now().timestamp()
            ],
        )
        .await?;
    }
    Ok(inserted)
}

/// What the recovery that gave up did to the job it released, which makes
/// its notice ready for the filer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Settlement {
    /// It recomputed the job, which rests on the cut turn.
    Settled,
    /// The give-up released no cut turn (one left as it is, or a Codex turn),
    /// so there was nothing to settle.
    NothingToSettle,
}

impl Settlement {
    fn as_str(self) -> &'static str {
        match self {
            Settlement::Settled => "settled",
            Settlement::NothingToSettle => "nothing_to_settle",
        }
    }
}

/// Who filed `job_id`'s work: the node that delegated a task, or the
/// coordinator of a node's issue. A thread's own session has no filer above
/// it; its transcript is where it hears.
async fn filer_for_job_conn(conn: &TrackedConnection, job_id: &str) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT parent_job_id, issue_id FROM jobs WHERE id = ?1",
            params![job_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let (parent_job_id, issue_id) = (row.opt_text(0)?, row.opt_text(1)?);
    drop(rows);
    if parent_job_id.is_some() {
        return Ok(parent_job_id);
    }
    match issue_id {
        Some(issue_id) => {
            crate::orchestrator::wakes::coordinating_job_for_child(conn, &issue_id).await
        }
        None => Ok(None),
    }
}

/// Which ready filer notices a delivery pass may take.
///
/// The filer is told the status the node settled as, so a notice is
/// delivered only once it is ready: the recovery that gave up has settled the
/// job it released (or found nothing to settle) and recorded so on its
/// `watchdog_give_up_notices` row. Delivery itself never recomputes a job: a
/// recompute is a live workflow sweep, and an owed message is no authority
/// for one.
enum Pass<'a> {
    /// The recovery that gave up on `run_id`, right after it made its notice
    /// ready.
    Settled { run_id: &'a str },
    /// The periodic retry for a filer that could not be addressed then.
    Retry,
}

/// Deliver the ready filer notices `pass` may take, inside one transaction,
/// and return the filers that were told.
async fn deliver_owed_filer_notices_conn(
    conn: &TrackedConnection,
    now: i64,
    pass: &Pass<'_>,
) -> DbResult<Vec<String>> {
    let node_prefix = system_direct_once_message_id(NODE_KEY_PREFIX);
    let filer_prefix = system_direct_once_message_id(FILER_KEY_PREFIX);
    let run_id = match pass {
        Pass::Settled { run_id } => Some(*run_id),
        Pass::Retry => None,
    };
    let mut owed = Vec::new();
    {
        let mut rows = conn
            .query(
                "SELECT n.notice_id, m.content, n.job_id
                   FROM watchdog_give_up_notices n
                   JOIN messages m ON m.id = n.notice_id
                  WHERE n.ready_at IS NOT NULL AND n.created_at >= ?1
                    AND (?2 IS NULL OR n.run_id = ?2)
                    AND NOT EXISTS (
                      SELECT 1 FROM messages f WHERE f.id = ?3 || substr(n.notice_id, ?4)
                    )",
                params![
                    now.saturating_sub(OWED_FILER_WINDOW_SECS),
                    run_id,
                    filer_prefix.as_str(),
                    node_prefix.len() as i64 + 1
                ],
            )
            .await?;
        while let Some(row) = rows.next().await? {
            owed.push((row.text(0)?, row.text(1)?, row.text(2)?));
        }
    }
    let mut told = Vec::new();
    for (message_id, sentence, job_id) in owed {
        let Some(filer) = filer_for_job_conn(conn, &job_id).await? else {
            continue;
        };
        // A parent already told this child stopped on this same cut, with
        // what it returned and what to do, has its one notice of it
        // (`messages::system`); the node's own notice keeps recovery's reason.
        // A give-up keyed on a lease names no turn and matches no cut notice.
        let cut_turn = &message_id[node_prefix.len()..];
        if crate::messages::system::told_of_cut_conn(conn, &job_id, cut_turn, &filer).await? {
            continue;
        }
        let Some(filer_run) = latest_run_conn(conn, &filer).await? else {
            continue;
        };
        let node_uri = cairn_core_base::jobs::queries::home_uri_for_job_conn(conn, &job_id)
            .await?
            .unwrap_or_else(|| job_id.clone());
        let status = cairn_core_base::storage::query_opt_text_conn(
            conn,
            "SELECT status FROM jobs WHERE id = ?1",
            params![job_id.as_str()],
        )
        .await?
        .unwrap_or_else(|| "unknown".to_string());
        let (_, _, inserted) = insert_system_direct_push_once_conn(
            conn,
            &filer,
            Some(&filer_run),
            &filer_message(&node_uri, &status, &sentence),
            DeliveryUrgency::Steer,
            &format!("{FILER_KEY_PREFIX}{}", &message_id[node_prefix.len()..]),
        )
        .await?;
        if inserted {
            told.push(filer);
        }
    }
    Ok(told)
}

/// The periodic retry: deliver every ready filer notice `db` still owes, and
/// nudge the filers told.
pub(crate) async fn deliver_owed_filer_notices(orch: &Orchestrator, db: &LocalDb) -> usize {
    deliver_owed_filer_notices_at(orch, db, chrono::Utc::now().timestamp()).await
}

/// [`deliver_owed_filer_notices`] as of `now`.
pub(crate) async fn deliver_owed_filer_notices_at(
    orch: &Orchestrator,
    db: &LocalDb,
    now: i64,
) -> usize {
    match db
        .write(|conn| {
            Box::pin(async move { deliver_owed_filer_notices_conn(conn, now, &Pass::Retry).await })
        })
        .await
    {
        Ok(told) => {
            nudge(orch, &told);
            told.len()
        }
        Err(error) => {
            log::warn!("failed to deliver owed watchdog give-up notices: {error}");
            0
        }
    }
}

/// Record that the give-up of `identity` has been settled, which makes its
/// notice ready. A write of its own, so that a delivery failing afterwards
/// cannot take readiness back with it.
pub(super) async fn mark_ready(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    settlement: Settlement,
    now: i64,
) -> DbResult<()> {
    let identity = identity.clone();
    db.write(|conn| {
        let identity = identity.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE watchdog_give_up_notices SET ready_at = ?1, settlement = ?2
                  WHERE run_id = ?3 AND session_id = ?4 AND provider_turn_id = ?5
                    AND generation = ?6 AND ready_at IS NULL",
                params![
                    now,
                    settlement.as_str(),
                    identity.run_id.as_str(),
                    identity.session_id.as_str(),
                    identity.provider_turn_id.as_str(),
                    identity.generation.as_str()
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
}

/// The give-ups from the last day whose settlement is not yet recorded: their
/// recovery stopped before settling (a restart), or its settlement failed.
pub(super) async fn unready_give_ups(db: &LocalDb, now: i64) -> DbResult<Vec<WatchdogIdentity>> {
    db.query_all(
        "SELECT DISTINCT run_id, session_id, provider_turn_id, generation
           FROM watchdog_give_up_notices
          WHERE ready_at IS NULL AND created_at >= ?1",
        (now.saturating_sub(OWED_FILER_WINDOW_SECS),),
        |row| {
            Ok(WatchdogIdentity {
                run_id: row.text(0)?,
                session_id: row.text(1)?,
                provider_turn_id: row.text(2)?,
                generation: row.text(3)?,
            })
        },
    )
    .await
}

/// Called by the recovery that gave up on `identity`, once it has settled the
/// job it released: mark that give-up's notice ready, then tell its filer.
/// Returns how many filers were told. Whatever fails here, the periodic sweep
/// finishes: an unready give-up is settled again, a ready one is retried.
pub(super) fn tell_filer_after_settlement(
    orch: &Orchestrator,
    db: std::sync::Arc<LocalDb>,
    identity: &WatchdogIdentity,
    settlement: Settlement,
) -> usize {
    let now = chrono::Utc::now().timestamp();
    if let Err(error) = cairn_core_base::storage::run_db_blocking({
        let db = db.clone();
        let identity = identity.clone();
        move || async move {
            mark_ready(&db, &identity, settlement, now)
                .await
                .map_err(|error| error.to_string())
        }
    }) {
        log::warn!("failed to record the settlement of a watchdog give-up: {error}");
        return 0;
    }
    let run_id = identity.run_id.clone();
    match cairn_core_base::storage::run_db_blocking(move || async move {
        db.write(|conn| {
            let run_id = run_id.clone();
            Box::pin(async move {
                deliver_owed_filer_notices_conn(conn, now, &Pass::Settled { run_id: &run_id }).await
            })
        })
        .await
        .map_err(|error| error.to_string())
    }) {
        Ok(told) => {
            nudge(orch, &told);
            told.len()
        }
        Err(error) => {
            log::warn!("failed to deliver watchdog give-up notices: {error}");
            0
        }
    }
}

fn nudge(orch: &Orchestrator, told: &[String]) {
    for filer in told {
        if let Err(error) =
            crate::messages::delivery::nudge_job_for_urgency(orch, filer, DeliveryUrgency::Steer)
        {
            log::warn!(
                "watchdog give-up notice for {filer} is queued but the nudge failed: {error}"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_give_up_reason_reads_as_words() {
        for reason in [
            "provider_silence_recovery_budget_exhausted",
            "provider_silence_recovery_reservation_failed",
            "provider_silence_successor_failed",
            "post_tool_interrupt_successor_failed",
            "post_tool_interrupt_settlement_pending",
            "provider_silence_terminalization_failed",
            crate::runs::outage::RUNNER_OUTAGE_RECOVERY,
            "watchdog_target_validation_failed",
        ] {
            let words = reason_in_words(reason, None);
            assert!(
                !words.contains('`') && !words.contains('_'),
                "{reason}: {words}"
            );
        }
    }
}
