//! The evidence wake: the proposing thread is woken once to supersede a tenet,
//! correct course, or dismiss a row that misreads the work, when either
//!
//! - a merge retired it: one settled `retires` row is enough, because a merge
//!   that deletes a mechanism happens once and could never accumulate; or
//! - the decayed weight of its contradictions that no wake has counted yet
//!   crosses [`WAKE_THRESHOLD`], for gradual drift.
//!
//! A dismissed row ([`super::dismissal`]) is neither counted nor consumed.
//!
//! Eligibility is per row, never a timestamp edge. A wake consumes exactly the
//! rows it listed, of both signs, stamping each one's `consumed_by_wake` with
//! the wake's message id in the same write that queues the message. A row that
//! replicates in late, from a machine that was offline or whose push was
//! delayed, arrives unconsumed and counts toward the next wake, however old
//! its `evaluated_at`. Settling is not a delivery watermark, so no clock
//! comparison can stand in for "no wake has counted this".
//!
//! Only the machine owning the newest unconsumed row fires, and only once that
//! row is [`WAKE_SETTLE_SECS`] old, by which time every online replica has
//! pulled the same rows and agrees on which is newest, so two online machines
//! never fire over the same rows. Consumption marks land on the evidence rows'
//! own primary keys, so two machines consuming different rows never overwrite
//! each other under last-writer-wins. The message id derives from the consumed
//! ids: a wake over the same rows is the same message row, and finding it
//! already sent re-stamps those rows rather than sending it twice.
//!
//! The recipient is the proposing thread, whatever thread merged the change.
//! A retirement whose proposer is closed would otherwise never be read, so it
//! goes to the active thread owning the merging issue instead, saying so. A
//! recipient that cannot be reached yet (a closed thread with no such
//! substitute, a thread with no run) leaves every row unconsumed, so the next
//! sweep retries.
//!
//! `tenets.contradiction_alerted_at` records when the last wake fired, for
//! display only.

use crate::messages::queued::DeliveryUrgency;
use cairn_db::turso::params;

use super::worker::EvidenceDeps;
use super::{stable_id, utc_date, HALF_LIFE_DAYS, WAKE_SETTLE_SECS, WAKE_THRESHOLD};
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

pub const SIGN_CONTRADICTS: &str = "contradicts";
pub const SIGN_RETIRES: &str = "retires";

/// One unconsumed, undismissed row a wake may list: a contradiction or a
/// retirement.
#[derive(Debug, Clone, PartialEq)]
pub struct OwedRow {
    pub id: String,
    pub source_uri: String,
    /// `contradicts` or `retires`.
    pub sign: String,
    pub confidence: f64,
    pub owner_device_id: String,
    pub evaluated_at: i64,
    /// A retirement's evidence: the merge, and what of it matched the tenet.
    pub detail: Option<String>,
    /// The issue the row's event concluded, when recorded.
    pub issue_id: Option<String>,
}

impl OwedRow {
    fn retires(&self) -> bool {
        self.sign == SIGN_RETIRES
    }
}

/// A contradiction's weight at `now`: its confidence, halved every
/// [`HALF_LIFE_DAYS`].
pub fn decayed(confidence: f64, evaluated_at: i64, now: i64) -> f64 {
    let age_days = (now - evaluated_at).max(0) as f64 / 86_400.0;
    confidence * 0.5f64.powf(age_days / HALF_LIFE_DAYS)
}

/// The summed decayed weight of the contradictions in `rows` at `now`.
/// Retirements carry no weight: one alone is due.
pub fn weight(rows: &[OwedRow], now: i64) -> f64 {
    rows.iter()
        .filter(|row| row.sign == SIGN_CONTRADICTS)
        .map(|row| decayed(row.confidence, row.evaluated_at, now))
        .sum()
}

/// The newest row, by `evaluated_at` then `id`: the row whose owner fires.
fn newest(rows: &[OwedRow]) -> Option<&OwedRow> {
    rows.iter()
        .max_by(|a, b| (a.evaluated_at, &a.id).cmp(&(b.evaluated_at, &b.id)))
}

/// Whether `device` may fire a wake over `rows` at `now`.
fn due(rows: &[OwedRow], device: &str, now: i64) -> bool {
    newest(rows).is_some_and(|row| {
        row.owner_device_id == device && row.evaluated_at <= now - WAKE_SETTLE_SECS
    }) && (rows.iter().any(OwedRow::retires) || weight(rows, now) >= WAKE_THRESHOLD)
}

/// The message id of a wake over `rows`: derived from the set of rows it
/// consumes, independent of order, so the same wake is always the same row.
fn wake_id(tenet_id: &str, rows: &[OwedRow]) -> String {
    let mut ids: Vec<&str> = rows.iter().map(|row| row.id.as_str()).collect();
    ids.sort_unstable();
    stable_id(
        "tenet-contradiction",
        &format!("{tenet_id}:{}", ids.join(",")),
    )
}

/// The tenet's contradictions and retirements no wake has consumed yet and its
/// thread has not dismissed, oldest first. The predicate is spelled as the
/// `tenet_evidence_unconsumed` partial index spells it.
pub(super) async fn unconsumed_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
) -> DbResult<Vec<OwedRow>> {
    let mut rows = conn
        .query(
            "SELECT e.id, e.source_uri, e.sign, e.confidence, e.owner_device_id, e.evaluated_at,
                    e.detail, ev.issue_id
             FROM tenet_evidence e LEFT JOIN tenet_evidence_events ev ON ev.id = e.event_id
             WHERE e.tenet_id = ?1 AND e.sign IN ('contradicts','retires')
               AND e.consumed_by_wake IS NULL AND e.dismissed_at IS NULL
             ORDER BY e.evaluated_at, e.id",
            params![tenet_id],
        )
        .await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(OwedRow {
            id: row.text(0)?,
            source_uri: row.text(1)?,
            sign: row.text(2)?,
            confidence: row.f64(3)?,
            owner_device_id: row.text(4)?,
            evaluated_at: row.i64(5)?,
            detail: row.opt_text(6)?,
            issue_id: row.opt_text(7)?,
        });
    }
    Ok(out)
}

/// Stamp exactly `rows` as consumed by `wake`. Every row must still be
/// unconsumed; otherwise the write fails, rolling back with it, rather than
/// let one message claim rows another wake counted.
async fn consume_conn(
    conn: &cairn_db::storage::TrackedConnection,
    rows: &[OwedRow],
    wake: &str,
    now: i64,
) -> DbResult<()> {
    for row in rows {
        let stamped = conn
            .execute(
                "UPDATE tenet_evidence SET consumed_by_wake = ?1, consumed_at = ?2
                 WHERE id = ?3 AND consumed_by_wake IS NULL",
                params![wake, now, row.id.as_str()],
            )
            .await?;
        if stamped != 1 {
            return Err(DbError::internal(format!(
                "tenet evidence {} was consumed while wake {wake} was firing",
                row.id
            )));
        }
    }
    Ok(())
}

/// Fire every wake this machine owes, in every database. Also the retry path
/// for a wake whose recipient could not be reached before. Returns how many
/// fired.
pub async fn recheck_contradictions(deps: &dyn EvidenceDeps) -> usize {
    let device = deps.this_device();
    let mut fired = 0;
    for db in deps.dbs().await {
        let now = deps.now();
        let candidates = match db
            .query_all(
                "SELECT DISTINCT t.id
                 FROM tenets t JOIN tenet_evidence e ON e.tenet_id = t.id
                 WHERE t.status = 'approved' AND e.sign IN ('contradicts','retires')
                   AND e.consumed_by_wake IS NULL AND e.dismissed_at IS NULL",
                (),
                |row| row.text(0),
            )
            .await
        {
            Ok(rows) => rows,
            Err(error) => {
                log::warn!("tenet evidence wake sweep could not read candidates: {error}");
                continue;
            }
        };
        for tenet_id in candidates {
            // A read first, so a machine that does not own the wake never
            // opens a write for it.
            let rows = {
                let tenet_id = tenet_id.clone();
                db.read(move |conn| {
                    let tenet_id = tenet_id.clone();
                    Box::pin(async move { unconsumed_conn(conn, &tenet_id).await })
                })
                .await
            };
            match rows {
                Ok(rows) if due(&rows, &device, now) => {}
                Ok(_) => continue,
                Err(error) => {
                    log::warn!("tenet evidence wake sweep could not read {tenet_id}: {error}");
                    continue;
                }
            }
            match fire(deps, &db, &tenet_id, &device, now).await {
                Ok(true) => fired += 1,
                Ok(false) => {}
                Err(error) => log::warn!("tenet evidence wake for {tenet_id} failed: {error}"),
            }
        }
    }
    fired
}

/// Fire one tenet's wake if it is still owed, re-checking everything inside
/// one write. Reports whether a message was queued.
pub async fn fire(
    deps: &dyn EvidenceDeps,
    db: &LocalDb,
    tenet_id: &str,
    device: &str,
    now: i64,
) -> Result<bool, String> {
    let tenet_id = tenet_id.to_string();
    let device = device.to_string();
    let recipient = db
        .write(move |conn| {
            let tenet_id = tenet_id.clone();
            let device = device.clone();
            Box::pin(async move { fire_conn(conn, &tenet_id, &device, now).await })
        })
        .await
        .map_err(|error| error.to_string())?;
    let Some((job_id, project_id)) = recipient else {
        return Ok(false);
    };
    deps.nudge(&job_id);
    crate::tenets::emit_changed(deps.emitter(), &project_id, "update");
    Ok(true)
}

async fn thread_active_conn(
    conn: &cairn_db::storage::TrackedConnection,
    thread_id: &str,
) -> DbResult<Option<bool>> {
    Ok(cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT status FROM threads WHERE id = ?1",
        params![thread_id],
    )
    .await?
    .map(|status| {
        crate::models::ThreadStatus::parse(&status).is_ok_and(|status| status.is_active())
    }))
}

/// Who reads the wake: the proposing thread while it is active. When it is
/// closed and a merge retired the tenet, the active thread that owns the
/// merging issue, with the closed proposer's label for the message. `None`
/// keeps the wake owed.
async fn recipient_conn(
    conn: &cairn_db::storage::TrackedConnection,
    proposer: &str,
    rows: &[OwedRow],
) -> DbResult<Option<(String, Option<String>)>> {
    match thread_active_conn(conn, proposer).await? {
        Some(true) => return Ok(Some((proposer.to_string(), None))),
        Some(false) => {}
        None => return Ok(None),
    }
    let Some(issue_id) = rows
        .iter()
        .rev()
        .filter(|row| row.retires())
        .find_map(|row| row.issue_id.clone())
    else {
        return Ok(None);
    };
    let Some(owner) = cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT COALESCE(i.parent_thread_id,
                         (SELECT j.thread_id FROM jobs j WHERE j.id = i.parent_job_id))
         FROM issues i
         WHERE i.id = ?1
           AND COALESCE(i.parent_thread_id,
                        (SELECT j.thread_id FROM jobs j WHERE j.id = i.parent_job_id)) IS NOT NULL",
        params![issue_id.as_str()],
    )
    .await?
    else {
        return Ok(None);
    };
    if owner == proposer || thread_active_conn(conn, &owner).await? != Some(true) {
        return Ok(None);
    }
    let label = super::dismissal::thread_label_conn(conn, proposer).await?;
    Ok(Some((owner, Some(label))))
}

async fn fire_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
    device: &str,
    now: i64,
) -> DbResult<Option<(String, String)>> {
    let mut rows = conn
        .query(
            &crate::tenets::read::select_sql("t.id = ?1"),
            params![tenet_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let tenet = crate::tenets::read::decode(&row)?;
    drop(rows);
    if tenet.status != crate::tenets::TenetStatus::Approved {
        return Ok(None);
    }
    let owed = unconsumed_conn(conn, tenet_id).await?;
    if !due(&owed, device, now) {
        return Ok(None);
    }

    let message_id = wake_id(tenet_id, &owed);
    if cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT id FROM messages WHERE id = ?1",
        params![message_id.as_str()],
    )
    .await?
    .is_some()
    {
        // This wake was already sent and listed exactly these rows; only its
        // consumption stamps are missing here. Restore them instead of
        // sending it again.
        consume_conn(conn, &owed, &message_id, now).await?;
        return Ok(None);
    }

    let Some((thread_id, closed_proposer)) =
        recipient_conn(conn, &tenet.proposing_thread_id, &owed).await?
    else {
        return Ok(None);
    };
    let job_id = crate::threads::ensure_thread_session_conn(conn, &thread_id, None).await?;
    let Some(run_id) = cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, id DESC LIMIT 1",
        params![job_id.as_str()],
    )
    .await?
    else {
        return Ok(None);
    };

    consume_conn(conn, &owed, &message_id, now).await?;
    conn.execute(
        "UPDATE tenets SET contradiction_alerted_at = ?1 WHERE id = ?2",
        params![now, tenet_id],
    )
    .await?;

    let project_key = cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT key FROM projects WHERE id = ?1",
        params![tenet.project_id.as_str()],
    )
    .await?
    .unwrap_or_default();
    let content = message(
        &tenet,
        &project_key,
        &owed,
        closed_proposer.as_deref(),
        tenet.contradiction_alerted_at,
        now,
    );
    cairn_attention::direct::insert_system_direct_push_with_message_id_conn(
        conn,
        &job_id,
        &run_id,
        &content,
        DeliveryUrgency::Steer,
        Some(&format!("tenet-contradiction:{tenet_id}")),
        &message_id,
    )
    .await?;
    Ok(Some((job_id, tenet.project_id)))
}

/// A retirement's evidence as one clause: the deleted files with their removed
/// line counts, then the removed definitions and keys, then the terms that tie
/// them to the tenet.
fn retirement_evidence(detail: &serde_json::Value) -> String {
    let strings = |key: &str| -> Vec<String> {
        detail[key]
            .as_array()
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| item.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    };
    let mut parts = Vec::new();
    let files: Vec<String> = detail["deleted_files"]
        .as_array()
        .map(|files| {
            files
                .iter()
                .map(|file| {
                    format!(
                        "{} (\u{2212}{} lines)",
                        file["path"].as_str().unwrap_or("?"),
                        file["removed_lines"].as_i64().unwrap_or(0)
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    if !files.is_empty() {
        parts.push(format!("deleted {}", files.join(", ")));
    }
    let symbols = strings("removed_symbols");
    if !symbols.is_empty() {
        parts.push(format!("removed {}", symbols.join(", ")));
    }
    let terms = strings("matched_terms");
    if !terms.is_empty() {
        parts.push(format!("which its text names as {}", terms.join(", ")));
    }
    if parts.is_empty() {
        "the mechanism it describes".to_string()
    } else {
        parts.join("; ")
    }
}

/// The wake's text. It presents each verdict as the judge's reading, never as
/// fact, and asks the thread to judge it: the judge is often wrong, so the
/// thread must not be told the work contradicts or retired the tenet. A
/// retirement leads, naming the merge and what it deleted. It lists exactly
/// the rows the wake consumes: on a later wake that is everything the last
/// alert did not count, which can include a row dated before that alert if it
/// replicated in after it.
fn message(
    tenet: &crate::tenets::TenetRow,
    project_key: &str,
    rows: &[OwedRow],
    closed_proposer: Option<&str>,
    last_alerted: Option<i64>,
    now: i64,
) -> String {
    let number = tenet.number;
    let text = &tenet.statement;
    let uri = crate::tenets::tenet_uri(project_key, number);
    let mut out = String::new();
    if let Some(proposer) = closed_proposer {
        out.push_str(&format!(
            "Tenet #{number} was proposed by {proposer}, which is closed, so this reaches the thread that owns the merging issue.\n\n"
        ));
    }
    let retirements: Vec<&OwedRow> = rows.iter().filter(|row| row.retires()).collect();
    for row in &retirements {
        let detail: serde_json::Value = row
            .detail
            .as_deref()
            .and_then(|detail| serde_json::from_str(detail).ok())
            .unwrap_or_default();
        let commit: String = detail["merge_commit"]
            .as_str()
            .unwrap_or("?")
            .chars()
            .take(12)
            .collect();
        let pr = detail["pr_url"]
            .as_str()
            .map(|url| format!("{url}, "))
            .unwrap_or_default();
        out.push_str(&format!(
            "The merge of {} ({pr}commit {commit}) deleted what tenet #{number} describes: {}. The judge reads this as retiring the tenet (p={:.2}).\n",
            row.source_uri,
            retirement_evidence(&detail),
            row.confidence
        ));
    }
    if !retirements.is_empty() {
        out.push_str(&format!("\n#{number} \u{2014} {text}\n\n"));
        out.push_str(&format!(
            "If so, propose its successor: append to cairn:@/tenets with `{{statement, rationale, supersedes:[{number}]}}`; the verdict stays the operator's. "
        ));
        if closed_proposer.is_some() {
            out.push_str("If the tenet still holds, say so to the operator: only the proposing thread can dismiss the row.\n");
        } else {
            out.push_str(&format!(
                "If the tenet still holds, dismiss the row (patch {uri} with `dismiss:{{source, reason}}`).\n"
            ));
        }
    }

    let contradictions: Vec<&OwedRow> = rows.iter().filter(|row| !row.retires()).collect();
    if contradictions.is_empty() {
        out.push_str(&format!("Full record: {uri}"));
        return out;
    }
    if !retirements.is_empty() {
        out.push('\n');
    }
    out.push_str(&format!(
        "The evidence judge reads concluded work as contradicting tenet #{number} (weight {:.2}, threshold {WAKE_THRESHOLD}).\n",
        weight(rows, now)
    ));
    if retirements.is_empty() {
        out.push_str(&format!("\n#{number} \u{2014} {text}\n"));
    }
    match last_alerted {
        None => out.push_str("Contradicting evidence since approval:\n"),
        Some(at) => out.push_str(&format!(
            "Contradicting evidence not counted by the last alert ({}):\n",
            utc_date(at, "%Y-%m-%d")
        )),
    }
    for row in contradictions {
        out.push_str(&format!(
            "- contradicts {} ({:.2}, {})\n",
            row.source_uri,
            row.confidence,
            utc_date(row.evaluated_at, "%Y-%m-%d")
        ));
    }
    out.push_str(&format!(
        "Full record: {uri}\n\njudge: if the work contradicts the tenet, supersede it (propose a successor with supersedes:[{number}]) or correct course; if the judge misread the work, dismiss the row (patch this tenet with dismiss:{{source, reason}})"
    ));
    out
}
