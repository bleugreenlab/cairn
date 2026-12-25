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

const OWED_FILER_WINDOW_SECS: i64 = 24 * 60 * 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Standing {
    Cut { at: i64, silent: Option<i64> },
    LeftAsIs { since: i64 },
}

struct GaveUpTurn {
    job_id: String,
    key: String,
    standing: Standing,
}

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

#[doc(hidden)]
pub async fn announce_recovery_gave_up_conn(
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum Settlement {
    Settled,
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

enum Pass<'a> {
    Settled { run_id: &'a str },
    Retry,
}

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

#[doc(hidden)]
pub async fn deliver_owed_filer_notices(orch: &Orchestrator, db: &LocalDb) -> usize {
    deliver_owed_filer_notices_at(orch, db, chrono::Utc::now().timestamp()).await
}

#[doc(hidden)]
pub async fn deliver_owed_filer_notices_at(orch: &Orchestrator, db: &LocalDb, now: i64) -> usize {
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

#[doc(hidden)]
pub fn tell_filer_after_settlement(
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
