//! Cut-turn recovery facts. Transcript events record the same transitions for audit.

use serde_json::Value;
use turso::params;

use super::events::{decompress, CODEC_ZSTD_V1};
use super::{DbResult, RowExt, TrackedConnection};

pub const ATTEMPT_EVENT: &str = "system:restart_resume_attempt";
pub const GIVE_UP_EVENT: &str = "system:restart_resume_given_up";
pub const RECEIPT_EVENT: &str = "system:restart_resume_told";
pub const INVALIDATED_RECEIPT_EVENT: &str = "system:restart_resume_receipt_invalidated";
pub const OUTAGE_HELD: &str = "held_outage";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Transition {
    Attempt {
        ordinal: Option<i64>,
        outcome: Option<String>,
        reason: Option<String>,
    },
    GiveUp {
        reason: String,
        permanent: bool,
        reported_attempts: Option<i64>,
        first_attempt_at: Option<i64>,
    },
    Receipt,
    Unreadable(String),
}

#[derive(Debug, Clone)]
pub struct Source {
    pub event_id: String,
    pub turn_id: String,
    pub created_at: i64,
    pub timestamp: i64,
    pub sequence: i64,
    pub rowid: i64,
}
pub async fn insert(
    conn: &TrackedConnection,
    source: &Source,
    transition: &Transition,
) -> DbResult<()> {
    let (kind, attempt, outcome, reason, permanent, reported_attempts, first_attempt_at) =
        match transition {
            Transition::Attempt {
                ordinal,
                outcome,
                reason,
            } => (
                "attempt",
                *ordinal,
                outcome.as_deref(),
                reason.as_deref(),
                None,
                None,
                None,
            ),
            Transition::GiveUp {
                reason,
                permanent,
                reported_attempts,
                first_attempt_at,
            } => (
                "give_up",
                None,
                None,
                Some(reason.as_str()),
                Some(i64::from(*permanent)),
                *reported_attempts,
                *first_attempt_at,
            ),
            Transition::Receipt => ("receipt", None, None, None, None, None, None),
            Transition::Unreadable(reason) => (
                "unreadable",
                None,
                None,
                Some(reason.as_str()),
                None,
                None,
                None,
            ),
        };
    conn.execute(
        "INSERT INTO cut_resume_ledger
            (source_event_id, turn_id, created_at, timestamp, sequence, source_rowid, kind,
             attempt, outcome, reason, permanent, reported_attempts, first_attempt_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
         ON CONFLICT(source_event_id) DO NOTHING",
        params![
            source.event_id.as_str(),
            source.turn_id.as_str(),
            source.created_at,
            source.timestamp,
            source.sequence,
            source.rowid,
            kind,
            attempt,
            outcome,
            reason,
            permanent,
            reported_attempts,
            first_attempt_at
        ],
    )
    .await?;
    Ok(())
}

pub async fn ordered_transitions(
    db: &super::LocalDb,
    turn_id: &str,
) -> DbResult<Vec<(i64, Transition)>> {
    // Check the gate first. A hydration commit between these reads can only
    // make a pending cut available; it cannot expose a partially loaded cut.
    if db
        .query_opt(
            "SELECT 1 FROM cut_resume_pack_backfill WHERE turn_id = ?1 LIMIT 1",
            (turn_id.to_string(),),
            |row| row.i64(0),
        )
        .await?
        .is_some()
    {
        return Err(super::DbError::CutResumePackPending(turn_id.to_string()));
    }
    db.query_all(
        "SELECT kind, created_at, attempt, outcome, reason, permanent, reported_attempts, first_attempt_at
           FROM cut_resume_ledger
          WHERE turn_id = ?1
          ORDER BY created_at, sequence, source_rowid, source_event_id",
        (turn_id.to_string(),),
        |row| {
            let transition = match row.text(0)?.as_str() {
                "attempt" => Transition::Attempt { ordinal: row.opt_i64(2)?, outcome: row.opt_text(3)?, reason: row.opt_text(4)? },
                "give_up" => Transition::GiveUp { reason: row.text(4)?, permanent: row.i64(5)? != 0, reported_attempts: row.opt_i64(6)?, first_attempt_at: row.opt_i64(7)? },
                "receipt" => Transition::Receipt,
                "unreadable" => Transition::Unreadable(row.text(4)?),
                kind => return Err(super::DbError::Migration(format!("unknown cut resume transition {kind}"))),
            };
            Ok((row.i64(1)?, transition))
        },
    ).await
}

fn parse(kind: &str, text: &str) -> Result<Transition, String> {
    let body: Value = serde_json::from_str(text).map_err(|_| "invalid envelope JSON")?;
    if body.get("eventType").and_then(Value::as_str) != Some(kind) {
        return Err("envelope type does not match row".into());
    }
    if body.get("archived").is_some() {
        return Err("archive stub is not a transition envelope".into());
    }
    // The single-shot producer wrote a complete TranscriptEvent with no raw
    // body. A bare eventType (as in a stub) is not evidence of that attempt.
    if kind == ATTEMPT_EVENT
        && body.get("raw").is_none_or(Value::is_null)
        && body.get("isError").and_then(Value::as_bool) == Some(false)
        && body
            .get("sessionId")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty())
    {
        return Ok(Transition::Attempt {
            ordinal: None,
            outcome: None,
            reason: None,
        });
    }
    let raw = body
        .get("raw")
        .and_then(Value::as_object)
        .ok_or("missing raw object")?;
    let integer = |key| match raw.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_i64()
            .filter(|n| *n >= 0)
            .map(Some)
            .ok_or("invalid numeric field"),
    };
    let string = |key| match raw.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_str()
            .map(|s| Some(s.to_string()))
            .ok_or("invalid string field"),
    };
    match kind {
        ATTEMPT_EVENT => {
            let ordinal = integer("attempt")?;
            let outcome = string("outcome")?;
            let reason = string("reason")?;
            match (ordinal, outcome.as_deref()) {
                (_, Some(OUTAGE_HELD)) if reason.is_some() => {}
                (
                    Some(1..),
                    Some("admitted" | "refused_transient" | "refused_permanent" | "held"),
                ) => {}
                _ => return Err("invalid attempt or outage hold".into()),
            }
            Ok(Transition::Attempt {
                ordinal,
                outcome,
                reason,
            })
        }
        GIVE_UP_EVENT => Ok(Transition::GiveUp {
            reason: string("reason")?.ok_or("missing give-up reason")?,
            permanent: match raw.get("permanent") {
                Some(Value::Bool(value)) => *value,
                None => false,
                _ => return Err("invalid permanence".into()),
            },
            reported_attempts: integer("attempts")?,
            first_attempt_at: integer("firstAttemptAt")?,
        }),
        RECEIPT_EVENT => Ok(Transition::Receipt),
        _ => Err("unsupported transition type".into()),
    }
}

fn decode(
    kind: &str,
    mode: &str,
    data: &str,
    codec: Option<&str>,
    blob: Option<&[u8]>,
) -> Transition {
    let result = match mode {
        "full" => parse(kind, data),
        "zstd" => (|| {
            if codec != Some(CODEC_ZSTD_V1) {
                return Err("unsupported archive codec".into());
            }
            let blob = blob.ok_or("missing archive bytes")?;
            let bytes = decompress(CODEC_ZSTD_V1, blob).map_err(|_| "invalid zstd payload")?;
            let text = std::str::from_utf8(&bytes).map_err(|_| "archive is not UTF-8")?;
            parse(kind, text)
        })(),
        _ => Err(format!("unsupported storage mode: {mode}")),
    };
    result.unwrap_or_else(Transition::Unreadable)
}

pub(super) const HOT_BACKFILL_SQL: &str =
    "SELECT e.id, e.turn_id, e.created_at, e.sequence, e.rowid,
            e.storage_mode, e.data, e.codec, e.data_blob, e.timestamp, t.id
       FROM events e INDEXED BY idx_events_type_run
       LEFT JOIN turns t ON t.id = e.turn_id
      WHERE e.event_type = ?1";

pub(super) async fn backfill(conn: &TrackedConnection) -> DbResult<()> {
    let started = std::time::Instant::now();
    let mut counts = std::collections::BTreeMap::new();
    let mut unreadable = 0;
    let mut unowned = 0;
    for &kind in LEDGER_EVENT_TYPES {
        let mut rows = conn.query(HOT_BACKFILL_SQL, (kind,)).await?;
        let mut candidates = Vec::new();
        while let Some(row) = rows.next().await? {
            let mode = row.text(5)?;
            *counts.entry((kind, mode.clone())).or_insert(0) += 1;
            let Some(turn_id) = row.opt_text(10)? else {
                // No turn can act on this event and there is no owner to
                // attach it to. Surface the missing identity, not a retry.
                unowned += 1;
                log::error!(
                    "cut resume ledger: unowned {kind} event {} (turn {:?})",
                    row.text(0)?,
                    row.opt_text(1)?
                );
                continue;
            };
            let blob = match row.get_value(8)? {
                turso::Value::Blob(bytes) => Some(bytes),
                _ => None,
            };
            let data = row.opt_text(6).unwrap_or_default();
            let codec = row.opt_text(7).unwrap_or_default();
            let transition = decode(
                kind,
                &mode,
                data.as_deref().unwrap_or_default(),
                codec.as_deref(),
                blob.as_deref(),
            );
            candidates.push((
                Source {
                    event_id: row.text(0)?,
                    turn_id,
                    created_at: row.i64(2)?,
                    timestamp: row.i64(9)?,
                    sequence: row.i64(3)?,
                    rowid: row.i64(4)?,
                },
                transition,
            ));
        }
        drop(rows);
        for (source, transition) in candidates {
            if matches!(transition, Transition::Unreadable(_)) {
                unreadable += 1;
            }
            if kind == RECEIPT_EVENT
                && invalidate_receipt(conn, &source.event_id, &source.turn_id).await?
                && matches!(transition, Transition::Receipt)
            {
                continue;
            }
            insert(conn, &source, &transition).await?;
        }
    }
    queue_packed_history(conn).await?;
    if unreadable > 0 {
        log::error!("cut resume ledger backfill encountered {unreadable} unreadable events");
    }
    log::info!(
        "cut resume ledger backfill: {counts:?}, unreadable={unreadable}, unowned={unowned}, elapsed={:?}",
        started.elapsed()
    );
    Ok(())
}

async fn invalidate_receipt(conn: &TrackedConnection, id: &str, turn: &str) -> DbResult<bool> {
    let count = conn.execute(
        "UPDATE events
            SET event_type = ?1,
                data = CASE WHEN json_valid(data) THEN json_set(data, '$.eventType', ?1) ELSE data END
          WHERE id = ?2
            AND (SELECT permanent = 1 AND reported_attempts = 0
                   FROM cut_resume_ledger
                  WHERE turn_id = ?3 AND kind = 'give_up'
                  ORDER BY created_at DESC, sequence DESC, source_rowid DESC, source_event_id DESC
                  LIMIT 1)",
        (INVALIDATED_RECEIPT_EVENT, id, turn),
    ).await?;
    Ok(count != 0)
}

const LEDGER_EVENT_TYPES: &[&str] = &[ATTEMPT_EVENT, GIVE_UP_EVENT, RECEIPT_EVENT];

/// Walk only live jobs with drained history. A later ordinary turn breaks the
/// episode; refused launches are links but own no ledger state themselves.
async fn queue_packed_history(conn: &TrackedConnection) -> DbResult<()> {
    let cut = |alias: &str| {
        format!(
        "({alias}.end_reason IN ('host_restart', 'orphaned_pending', 'crash', 'provider_failure')
          OR {})",
        crate::watchdog_handover::handed_over_cut_sql(alias),
    )
    };
    conn.execute(
        &format!(
            "WITH RECURSIVE archived AS (
                SELECT r.job_id, r.id AS run_id
                  FROM history_tier h JOIN history_tier_runs m ON m.scope_id = h.scope_id
                  JOIN runs r ON r.id = m.run_id
                  JOIN jobs j ON j.id = r.job_id
                 WHERE h.evicted_at IS NOT NULL AND j.status NOT IN ('complete', 'failed', 'cancelled')
             ), episode(job_id, turn_id, depth) AS (
                SELECT DISTINCT j.id, COALESCE(j.current_turn_id, (
                    SELECT t.id FROM turns t WHERE t.job_id = j.id
                    ORDER BY t.created_at DESC, t.sequence DESC LIMIT 1)), 0
                  FROM archived a JOIN jobs j ON j.id = a.job_id
                UNION ALL
                SELECT e.job_id, t.predecessor_id, e.depth + 1
                  FROM episode e JOIN turns t ON t.id = e.turn_id
                 WHERE e.depth < 79 AND t.predecessor_id IS NOT NULL
                   AND (t.end_reason = 'launch_refused' OR {cut})
             )
             INSERT INTO cut_resume_pack_backfill(turn_id, run_id)
             SELECT DISTINCT t.id, a.run_id
               FROM episode e JOIN turns t ON t.id = e.turn_id
               JOIN archived a ON a.job_id = e.job_id
              WHERE {cut} AND (t.run_id = a.run_id OR t.run_id IS NULL)",
            cut = cut("t"),
        ),
        (),
    ).await?;
    Ok(())
}

/// Finish the packed part of the upgrade once archive reads are available.
/// An offline pack leaves its mapping in place and is retried on a later pass.
pub async fn hydrate_packed_history(db: &super::LocalDb) -> DbResult<()> {
    use super::events::history::{EventFilter, HistoryReader, Provenance};
    use std::collections::BTreeMap;

    let pending = db
        .query_all(
            "SELECT p.run_id, p.turn_id,
                t.end_reason IN ('host_restart', 'orphaned_pending')
                 AND COALESCE(t.ended_at, t.updated_at) >= COALESCE((
                    SELECT applied_at - 3600 FROM cairn_schema_migrations
                     WHERE name = 'restart_resume_obligation'
                 ), 9223372036854775807)
           FROM cut_resume_pack_backfill p JOIN turns t ON t.id = p.turn_id",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.opt_i64(2)?.unwrap_or(0) != 0,
                ))
            },
        )
        .await?;
    let mut runs = BTreeMap::<String, BTreeMap<String, bool>>::new();
    for (run, turn, corrected) in pending {
        runs.entry(run).or_default().insert(turn, corrected);
    }
    let mut reader = HistoryReader::new(db);
    for (run, turns) in runs {
        let page = match reader
            .run_events(&run, EventFilter::types(LEDGER_EVENT_TYPES))
            .await
        {
            Ok(page) if matches!(page.provenance, Provenance::Pack(_)) => page,
            Ok(page) => {
                // A restored scope reads hot. A disagreement while the
                // catalog still says evicted is not proof of empty history.
                let evicted = db
                    .query_opt(
                        "SELECT 1 FROM history_tier_runs m
                       JOIN history_tier h ON h.scope_id = m.scope_id
                      WHERE m.run_id = ?1 AND h.evicted_at IS NOT NULL",
                        (run.clone(),),
                        |row| row.i64(0),
                    )
                    .await?
                    .is_some();
                if evicted {
                    log::error!(
                        "cut resume ledger: expected an evicted history pack for run {run}"
                    );
                    continue;
                }
                page
            }
            Err(error) => {
                log::error!("cut resume ledger: cannot hydrate history for run {run}: {error}");
                continue;
            }
        };
        let mut candidates = Vec::new();
        for row in page.rows {
            let event = row.event;
            let Some(turn) = event.turn_id else { continue };
            let Some(corrected) = turns.get(&turn) else {
                continue;
            };
            if *corrected
                && event.event_type == GIVE_UP_EVENT
                && event.id == format!("restart-resume-legacy-{turn}")
            {
                continue;
            }
            let transition =
                parse(&event.event_type, &event.data).unwrap_or_else(Transition::Unreadable);
            candidates.push((
                Source {
                    event_id: event.id,
                    turn_id: turn,
                    created_at: event.created_at,
                    timestamp: event.timestamp,
                    sequence: i64::from(event.sequence),
                    rowid: row.rowid,
                },
                transition,
            ));
        }
        let unreadable = candidates
            .iter()
            .filter(|row| matches!(row.1, Transition::Unreadable(_)))
            .count();
        db.write(|conn| {
            let candidates = candidates.clone();
            let run = run.clone();
            let turns: Vec<_> = turns.keys().cloned().collect();
            Box::pin(async move {
                for (source, transition) in candidates {
                    insert(conn, &source, &transition).await?;
                }
                conn.execute(
                    "DELETE FROM cut_resume_pack_backfill WHERE run_id = ?1",
                    (run,),
                )
                .await?;
                // A run-less cut can have ledger events on multiple runs.
                // Decide receipt validity only once all its packs are read.
                for turn in turns {
                    reconcile_packed_receipts(conn, &turn).await?;
                }
                Ok(())
            })
        })
        .await?;
        if unreadable != 0 {
            log::error!("cut resume ledger: {unreadable} unreadable packed events in run {run}");
        }
    }
    Ok(())
}

async fn reconcile_packed_receipts(conn: &TrackedConnection, turn: &str) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT source_event_id
           FROM cut_resume_ledger
          WHERE turn_id = ?1 AND kind = 'receipt'
            AND NOT EXISTS (SELECT 1 FROM cut_resume_pack_backfill WHERE turn_id = ?1)
            AND (SELECT permanent = 1 AND reported_attempts = 0
                   FROM cut_resume_ledger
                  WHERE turn_id = ?1 AND kind = 'give_up'
                  ORDER BY created_at DESC, sequence DESC, source_rowid DESC, source_event_id DESC
                  LIMIT 1)",
            (turn,),
        )
        .await?;
    let mut receipts = Vec::new();
    while let Some(row) = rows.next().await? {
        receipts.push(row.text(0)?);
    }
    drop(rows);
    for receipt in receipts {
        invalidate_receipt(conn, &receipt, turn).await?;
        conn.execute(
            "DELETE FROM cut_resume_ledger WHERE source_event_id = ?1",
            (receipt,),
        )
        .await?;
    }
    Ok(())
}
