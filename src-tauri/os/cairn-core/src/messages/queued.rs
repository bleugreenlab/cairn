//! User-controlled message queue for the job chat composer (CAIRN-1309).
//!
//! Operator messages and question answers share durable delivery timing, but
//! not authorship. `kind` keeps answers out of the operator's composer and watcher
//! digest; their canonical resolution receipt records who actually answered.
//!
//! While a job's agent is running, a user-typed follow-up is persisted here
//! rather than starting a competing turn. The [`Delivery`] tag records the
//! user's chosen timing:
//!
//! - [`Delivery::Queue`] (Enter, default): delivered at turn end / on the next
//!   resume.
//! - [`Delivery::Steer`] (Cmd+Enter): delivered at the next tool boundary,
//!   mid-turn, as soon as possible.
//!
//! A row is pending while `delivered_at` is NULL. Idle and active sends use the
//! same durable row; only a claim records delivery.
//!
//! Two boundaries consume pending rows:
//! the tool boundary peeks and claims deliverable rows by id
//! ([`claim_tool_boundary_by_id_async`]) only while they fit; the turn-end/resume claim
//! ([`claim_all_for_job`], from `continue_job_impl`) takes everything still
//! pending. A `steer` that never reaches a tool boundary is therefore never
//! stranded — the resume claim sweeps it up.

use cairn_common::ids;
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};

use cairn_core_base::storage::{run_db_blocking, DbResult, LocalDb, RowExt};

/// Canonical delivery urgency for inbound job-bound content. Defined in
/// `models::message`; re-exported here (and aliased as [`Delivery`]) so the
/// queued-message CRUD/claim logic keeps resolving the local name.
pub use crate::models::DeliveryUrgency;

pub type Delivery = DeliveryUrgency;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueuedMessage {
    pub(crate) id: String,
    pub(crate) job_id: String,
    pub(crate) content: String,
    pub(crate) delivery: Delivery,
    pub(crate) created_at: i64,
    pub(crate) delivered_at: Option<i64>,
    pub(crate) kind: QueuedMessageKind,
    pub(crate) resolution: Option<cairn_db::models::ResolutionReceipt>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum QueuedMessageKind {
    Operator,
    QuestionAnswer,
}

impl QueuedMessage {
    pub(crate) fn is_operator_message(&self) -> bool {
        self.kind == QueuedMessageKind::Operator
    }

    pub(crate) fn render(&self) -> String {
        if self.is_operator_message() {
            return format!("The user sent a follow-up message:\n{}", self.content);
        }
        let label = self
            .resolution
            .as_ref()
            .map(|receipt| {
                serde_json::from_value(serde_json::Value::String(receipt.surface.clone()))
                    .map(|surface| {
                        crate::authorization::permission::answerer_label(
                            surface,
                            receipt.actor.as_deref(),
                            receipt.provider.as_deref(),
                        )
                    })
                    .unwrap_or_else(|_| "an unknown answerer".to_string())
            })
            .unwrap_or_else(|| "an unknown answerer".to_string());
        format!("Question resolution from {label}:\n{}", self.content)
    }
}

impl ClaimFilter {
    fn select_sql(self) -> String {
        let delivery_filter = match self {
            Self::All => "",
            Self::ToolBoundary => " AND delivery IN ('passive', 'steer', 'interrupt')",
        };
        format!(
            "SELECT {SELECT_COLUMNS} FROM queued_messages
             WHERE job_id = ?1 AND delivered_at IS NULL{delivery_filter}
             ORDER BY created_at ASC, rowid ASC"
        )
    }

    fn update_sql(self) -> &'static str {
        match self {
            Self::All => {
                "UPDATE queued_messages SET delivered_at = ?1
                 WHERE job_id = ?2 AND delivered_at IS NULL"
            }
            Self::ToolBoundary => {
                "UPDATE queued_messages SET delivered_at = ?1
                 WHERE job_id = ?2 AND delivered_at IS NULL
                   AND delivery IN ('passive', 'steer', 'interrupt')"
            }
        }
    }
}

fn message_from_row(row: &cairn_db::turso::Row) -> DbResult<QueuedMessage> {
    let delivery =
        Delivery::parse(&row.text(3)?).map_err(cairn_core_base::storage::DbError::Row)?;
    Ok(QueuedMessage {
        id: row.text(0)?,
        job_id: row.text(1)?,
        content: row.text(2)?,
        delivery,
        created_at: row.i64(4)?,
        delivered_at: row.opt_i64(5)?,
        kind: match row.text(6)?.as_str() {
            "operator" => QueuedMessageKind::Operator,
            "question_answer" => QueuedMessageKind::QuestionAnswer,
            kind => {
                return Err(cairn_core_base::storage::DbError::Row(format!(
                    "unknown queued kind: {kind}"
                )))
            }
        },
        resolution: row
            .opt_text(7)?
            .map(|json| {
                serde_json::from_str(&json)
                    .map_err(|error| cairn_core_base::storage::DbError::Row(error.to_string()))
            })
            .transpose()?,
    })
}

const SELECT_COLUMNS: &str =
    "id, job_id, content, delivery, created_at, delivered_at, kind, resolution";

// ---------------------------------------------------------------------------
// CRUD
// ---------------------------------------------------------------------------

pub fn enqueue(
    db: &LocalDb,
    job_id: &str,
    content: &str,
    delivery: Delivery,
) -> Result<QueuedMessage, String> {
    let job_id = job_id.to_string();
    let content = content.to_string();
    run_db_blocking(move || async move { enqueue_async(db, &job_id, &content, delivery).await })
}

pub(crate) async fn enqueue_async(
    db: &LocalDb,
    job_id: &str,
    content: &str,
    delivery: Delivery,
) -> Result<QueuedMessage, String> {
    record_operator_message(db, job_id, content, delivery, None, None, None).await
}

pub fn enqueue_idempotent(
    db: &LocalDb,
    job_id: &str,
    content: &str,
    delivery: Delivery,
    request_id: &str,
) -> Result<QueuedMessage, String> {
    let job_id = job_id.to_string();
    let content = content.to_string();
    let request_id = request_id.to_string();
    run_db_blocking(move || async move {
        record_operator_message(
            db,
            &job_id,
            &content,
            delivery,
            Some(request_id),
            None,
            None,
        )
        .await
    })
}

/// The transport has established operator authority before supplying this actor.
pub fn enqueue_idempotent_attributed(
    db: &LocalDb,
    job_id: &str,
    content: &str,
    delivery: Delivery,
    request_id: &str,
    actor: &cairn_common::identity::PrincipalRef,
    source: Option<&cairn_db::operator_deliveries::OperatorSource>,
) -> Result<QueuedMessage, String> {
    let job_id = job_id.to_string();
    let content = content.to_string();
    let request_id = request_id.to_string();
    let source_payload = source
        .map(|source| {
            source.validate_content(&content)?;
            serde_json::to_string(source).map_err(|e| e.to_string())
        })
        .transpose()?;
    let provenance =
        serde_json::json!({"kind":"operator","surface":"job_queue","principal":actor}).to_string();
    if cairn_db::operator_deliveries::author_principal(&provenance).is_none() {
        return Err("operator source requires a human or machine principal".into());
    }
    run_db_blocking(move || async move {
        record_operator_message(
            db,
            &job_id,
            &content,
            delivery,
            Some(request_id),
            Some(provenance),
            source_payload,
        )
        .await
    })
}

/// Insert one pending operator message and give the job's watchers its catch-up copy.
async fn record_operator_message(
    db: &LocalDb,
    job_id: &str,
    content: &str,
    delivery: Delivery,
    request_id: Option<String>,
    author_provenance: Option<String>,
    source_payload: Option<String>,
) -> Result<QueuedMessage, String> {
    let delivered_at = None::<i64>;
    // A closed thread takes no new work. Every operator message enters the core
    // here, and it is persisted BEFORE any turn is admitted — the turn starts
    // behind a background nudge — so the turn-admission gate alone would accept
    // the text and then decline the nudge with nothing but a log line. Refuse
    // before writing. A follow-up to a turn still running on a just-closed
    // session is kept: closing does not cancel that turn, and the text is
    // claimed by the thread's next turn once it is reopened.
    if crate::threads::is_dormant_thread_session(db, job_id).await
        && !crate::messages::delivery::head_turn_active(db, job_id).await?
    {
        return Err(crate::threads::dormant_thread_refusal());
    }
    // New incomplete inputs still occupy the latest-delivery position. They
    // cannot be edited, but must prevent an older complete input being edited.
    let author_provenance =
        Some(author_provenance.unwrap_or_else(|| r#"{"kind":"unverified"}"#.into()));
    let source_payload = Some(source_payload.unwrap_or_else(|| "{}".into()));
    let timing_started = std::time::Instant::now();
    let id = request_id.unwrap_or_else(|| ids::mint_child(job_id));
    let job_id = job_id.to_string();
    let content = content.to_string();
    let now = chrono::Utc::now().timestamp();
    let verified_operator = author_provenance.as_deref().is_some_and(|provenance| {
        cairn_db::operator_deliveries::author_principal(provenance).is_some()
    });

    let recorded = db
        .write(|conn| {
            let id = id.clone();
            let job_id = job_id.clone();
            let content = content.clone();
            let author_provenance = author_provenance.clone();
            let source_payload = source_payload.clone();
            Box::pin(async move {
                let sql = format!("SELECT {SELECT_COLUMNS} FROM queued_messages WHERE id = ?1");
                let mut rows = conn.query(&sql, params![id.as_str()]).await?;
                if let Some(row) = rows.next().await? {
                    let existing = message_from_row(&row)?;
                    drop(rows);
                    let mut provenance_rows = conn.query(
                        "SELECT operator_author_provenance, operator_source_payload FROM queued_messages WHERE id = ?1",
                        params![id.as_str()],
                    ).await?;
                    let stored = provenance_rows.next().await?;
                    let stored_provenance = stored.as_ref().map(|row| row.opt_text(0)).transpose()?.flatten();
                    let stored_source = stored.as_ref().map(|row| row.opt_text(1)).transpose()?.flatten();
                    if stored_provenance != author_provenance || stored_source != source_payload {
                        return Err(cairn_core_base::storage::DbError::Row(
                            "queued-message request id belongs to different source authority".into(),
                        ));
                    }
                    if !existing.is_operator_message()
                        || existing.job_id != job_id
                        || existing.content != content
                        || existing.delivery != delivery
                    {
                        return Err(cairn_core_base::storage::DbError::Row(
                            "queued-message request id was reused for different content"
                                .to_string(),
                        ));
                    }
                    return Ok((existing, false));
                }
                conn.execute(
                    "INSERT INTO queued_messages
                 (id, job_id, content, delivery, created_at, delivered_at,
                  operator_source_payload, operator_author_provenance)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6,
                         ?8, ?7)",
                    params![
                        id.as_str(),
                        job_id.as_str(),
                        content.as_str(),
                        delivery.as_str(),
                        now,
                        delivered_at,
                        author_provenance.as_deref(),
                        source_payload.as_deref()
                    ],
                )
                .await?;
                // The operator's word to a child thread is its parent's to
                // know, in a line per sitting (tenet 1510). A failure to owe
                // that line never refuses his message: the transcript keeps
                // what he said either way.
                if verified_operator {
                    if let Err(error) = cairn_db::stored_status::parent_wakes::operator_messaged(
                        conn, &job_id, &id, now,
                    )
                    .await
                    {
                        log::warn!(
                            "operator message {id} to job {job_id}: could not owe its parent thread a line: {error}"
                        );
                    }
                }
                Ok((
                    QueuedMessage {
                        id,
                        job_id,
                        content,
                        delivery,
                        created_at: now,
                        delivered_at,
                        kind: QueuedMessageKind::Operator,
                        resolution: None,
                    },
                    true,
                ))
            })
        })
        .await
        .map_err(|error| format!("Failed to enqueue message: {error}"));

    // Every row in this table is text the operator typed at a job, so this is
    // where an operator message enters the core. Give the jobs watching that
    // node's issue their passive catch-up copy (CAIRN-3342); without it the
    // operator is the one participant whose interventions a coordinator never
    // sees. Best-effort — a failure here must not lose the operator's message.
    if let Ok((message, inserted)) = &recorded {
        if *inserted {
            let mut event = crate::resume_timing::ResumeTimingEvent::new("queue_enqueue_end")
                .elapsed(timing_started);
            event.job_id = Some(&message.job_id);
            event.queued_message_id = Some(&message.id);
            event.mode = Some(message.delivery.as_str());
            event.count = Some(1);
            event.bytes = Some(message.content.len());
            event.emit();
            if let Err(error) =
                crate::orchestrator::attention_delivery::create_catchup_pushes_for_job(
                    db,
                    &job_id,
                    &message.id,
                )
                .await
            {
                log::warn!("catch-up push creation for an operator message failed: {error}");
            }
        }
    }

    recorded.map(|(message, _)| message)
}

/// Queue a question's answer for its asker's next tool boundary, in the
/// transaction that records the answer. Committing the two together means a
/// reader who sees the answer also sees the row, so
/// [`take_question_answer_for_reader`] can never miss it, and a crash cannot
/// leave an answer the asker is never told about. The prompt id is the row id,
/// so one answer holds one row for the row's whole life.
///
/// `delivery` is `steer` for a turn that is simply running, so a turn ending
/// before its next tool boundary still wakes the job for the row. It is `passive`
/// for a turn another wait holds: a waking row counts toward `flush_on_idle`,
/// which would resume the job around that wait, while a passive one rides along
/// on whatever continues the job.
pub(crate) async fn insert_question_answer_conn(
    conn: &cairn_db::turso::Connection,
    prompt_id: &str,
    job_id: &str,
    content: &str,
    delivery: Delivery,
    now: i64,
    provenance: Option<&crate::turns::queries::ResolutionProvenance>,
) -> DbResult<()> {
    let resolution = cairn_db::models::ResolutionReceipt {
        id: provenance.map(|p| p.id.clone()),
        surface: provenance
            .map(|p| p.surface_name())
            .unwrap_or_else(|| "legacy_unknown".into()),
        provider: provenance.and_then(|p| p.provider.clone()),
        conversation: provenance.and_then(|p| p.conversation.clone()),
        actor: provenance.and_then(|p| p.actor.clone()),
        resolved_at: now * 1000,
    };
    let resolution = serde_json::to_string(&resolution)
        .map_err(|error| cairn_core_base::storage::DbError::Row(error.to_string()))?;
    conn.execute(
        "INSERT OR IGNORE INTO queued_messages
         (id, job_id, content, delivery, created_at, delivered_at, kind, resolution)
         VALUES (?1, ?2, ?3, ?4, ?5, NULL, 'question_answer', ?6)",
        params![
            prompt_id,
            job_id,
            content,
            delivery.as_str(),
            now,
            resolution
        ],
    )
    .await?;
    Ok(())
}

/// A reader in the asking job's own run is taking the answer directly, so its
/// pending boundary delivery would only repeat it. A reader in any other job
/// leaves the row alone: the asker has still not been told. The usual read finds
/// nothing pending and opens no write transaction.
pub async fn take_question_answer_for_reader(
    db: &LocalDb,
    reader_run_id: &str,
    prompt_id: &str,
) -> Result<(), String> {
    const PENDING_FOR_READER: &str = "id = ?1 AND delivered_at IS NULL
         AND job_id = (SELECT job_id FROM runs WHERE id = ?2)";
    let pending = db
        .query_all(
            format!("SELECT {SELECT_COLUMNS} FROM queued_messages WHERE {PENDING_FOR_READER}"),
            params![prompt_id.to_string(), reader_run_id.to_string()],
            message_from_row,
        )
        .await
        .map_err(|error| format!("Failed to read a question's queued answer: {error}"))?;
    if pending.is_empty() {
        return Ok(());
    }
    db.execute(
        format!("UPDATE queued_messages SET delivered_at = ?3 WHERE {PENDING_FOR_READER}"),
        params![
            prompt_id.to_string(),
            reader_run_id.to_string(),
            chrono::Utc::now().timestamp()
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("Failed to stamp a question's queued answer: {error}"))
}

/// Pending operator drafts for the composer, oldest first. Answer deliveries
/// remain pending for claims but are never editable composer chips.
pub fn list_pending_for_job(db: &LocalDb, job_id: &str) -> Result<Vec<QueuedMessage>, String> {
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        Ok(list_pending_for_job_async(db, &job_id)
            .await?
            .into_iter()
            .filter(QueuedMessage::is_operator_message)
            .collect())
    })
}

async fn list_pending_for_job_async(
    db: &LocalDb,
    job_id: &str,
) -> Result<Vec<QueuedMessage>, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let sql = format!(
                "SELECT {SELECT_COLUMNS} FROM queued_messages
                 WHERE job_id = ?1 AND delivered_at IS NULL
                 ORDER BY created_at ASC, rowid ASC"
            );
            let mut rows = conn.query(&sql, params![job_id.as_str()]).await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(message_from_row(&row)?);
            }
            Ok(out)
        })
    })
    .await
    .map_err(|error| format!("Failed to list queued messages: {error}"))
}

/// One of a job's operator messages by id, pending or delivered; `None` only
/// when the job holds no row with that id.
///
/// This is how a client whose enqueue response was lost learns whether the
/// write happened. The composer's request id is the row id, and a claim stamps
/// `delivered_at` rather than removing the row, so presence here is the durable
/// truth of that send for its whole life. Scoped to the job so an id cannot
/// read another job's message.
pub async fn find_for_job_async(
    db: &LocalDb,
    job_id: &str,
    id: &str,
) -> Result<Option<QueuedMessage>, String> {
    db.query_all(
        format!("SELECT {SELECT_COLUMNS} FROM queued_messages WHERE id = ?1 AND job_id = ?2 AND kind = 'operator'"),
        params![id.to_string(), job_id.to_string()],
        message_from_row,
    )
    .await
    .map(|rows| rows.into_iter().next())
    .map_err(|error| format!("Failed to read queued message: {error}"))
}

/// Edit a pending queued message in place. Delivered rows are left untouched.
pub fn update_content(db: &LocalDb, id: &str, content: &str) -> Result<bool, String> {
    let id = id.to_string();
    let content = content.to_string();
    run_db_blocking(move || async move {
        db.execute(
            "UPDATE queued_messages SET content = ?1,
                 operator_source_payload = CASE WHEN operator_author_provenance IS NOT NULL
                     THEN '{}' ELSE NULL END
             WHERE id = ?2 AND delivered_at IS NULL AND kind = 'operator'",
            params![content.as_str(), id.as_str()],
        )
        .await
        .map(|affected| affected == 1)
        .map_err(|error| format!("Failed to update queued message: {error}"))
    })
}

/// Promote/demote a pending queued message's delivery timing. Returns the
/// owning job id so callers can apply the delivery ladder immediately (for
/// example, promoting a chip to `interrupt` must stop the active turn now).
pub fn set_delivery(db: &LocalDb, id: &str, delivery: Delivery) -> Result<String, String> {
    let id = id.to_string();
    run_db_blocking(move || async move {
        db.write(|conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT job_id FROM queued_messages
                         WHERE id = ?1 AND delivered_at IS NULL AND kind = 'operator'",
                        params![id.as_str()],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Err(cairn_core_base::storage::DbError::Row(
                        "pending queued message not found".to_string(),
                    ));
                };
                let job_id = row.text(0)?;
                conn.execute(
                    "UPDATE queued_messages SET delivery = ?1
                     WHERE id = ?2 AND delivered_at IS NULL AND kind = 'operator'",
                    params![delivery.as_str(), id.as_str()],
                )
                .await?;
                Ok(job_id)
            })
        })
        .await
        .map_err(|error| format!("Failed to set queued message delivery: {error}"))
    })
}

/// Withdraw a pending queued message. Delivered rows are left untouched.
///
/// The guard is load-bearing rather than tidy. The composer deletes a chip from
/// a list it read a moment ago, so a delete can always reach a row the child
/// claimed in between — and once claimed, the operator has *said* that message:
/// the child has read it, and this row is the only record that a human authored
/// it, which the watchers' catch-up digest reads. An unguarded delete would race
/// the claim and erase a genuine operator message from every account of it. A
/// delivered row is silently left alone, as it is for an edit: the operator's
/// intent to withdraw simply arrived too late, and the chip is gone from the
/// pending strip either way.
pub fn delete(db: &LocalDb, id: &str) -> Result<(), String> {
    let id = id.to_string();
    run_db_blocking(move || async move {
        db.write(|conn| {
            let id = id.clone();
            Box::pin(async move {
                conn.execute(
                    "DELETE FROM queued_messages WHERE id = ?1 AND delivered_at IS NULL AND kind = 'operator'",
                    params![id.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .map_err(|error| format!("Failed to delete queued message: {error}"))
    })
}

// ---------------------------------------------------------------------------
// Claim paths
// ---------------------------------------------------------------------------

/// Atomically claim pending `steer` messages for a job (tool-boundary path).
///
/// Single MVCC transaction: SELECT the pending `steer` rows, then stamp the
/// same set `delivered_at = now`. A concurrent claim (a following tool boundary,
/// or the turn-end resume claim) cannot double-deliver the same row.
pub async fn claim_steer_for_job_async(
    db: &LocalDb,
    job_id: &str,
) -> Result<Vec<QueuedMessage>, String> {
    claim_for_job_inner(db, job_id, ClaimFilter::ToolBoundary).await
}

/// Atomically claim ALL pending messages for a job (turn-end / resume path),
/// regardless of delivery tag. This is what sweeps up a `steer` row that never
/// reached a tool boundary, plus every `queue` row.
pub(crate) fn claim_all_for_job(db: &LocalDb, job_id: &str) -> Result<Vec<QueuedMessage>, String> {
    let job_id = job_id.to_string();
    run_db_blocking(move || async move { claim_all_for_job_async(db, &job_id).await })
}

/// Whether any row a tool boundary would claim is pending for `job_id`,
/// without claiming it.
pub(crate) async fn peek_tool_boundary_pending_async(
    db: &LocalDb,
    job_id: &str,
) -> Result<bool, String> {
    peek_tool_boundary_for_job_async(db, job_id)
        .await
        .map(|pending| !pending.is_empty())
}

/// The rows a tool boundary would claim for `job_id`, in delivery order,
/// without claiming them.
pub(crate) async fn peek_tool_boundary_for_job_async(
    db: &LocalDb,
    job_id: &str,
) -> Result<Vec<QueuedMessage>, String> {
    db.query_all(
        ClaimFilter::ToolBoundary.select_sql(),
        params![job_id.to_string()],
        message_from_row,
    )
    .await
    .map_err(|error| format!("Failed to inspect queued messages: {error}"))
}

/// Claim one row a tool boundary peeked, stamping it delivered, only if it is
/// still exactly what was peeked: pending, tool-boundary deliverable, and with
/// the same content (an edit since the peek changes what would be delivered).
/// `false` when another claim took it first or it changed; the row is then
/// left as it is.
pub(crate) async fn claim_tool_boundary_by_id_async(
    db: &LocalDb,
    message: &QueuedMessage,
) -> Result<bool, String> {
    let id = message.id.clone();
    let job_id = message.job_id.clone();
    let content = message.content.clone();
    let now = chrono::Utc::now().timestamp();
    db.write(|conn| {
        let (id, job_id, content) = (id.clone(), job_id.clone(), content.clone());
        Box::pin(async move {
            let claimed = conn
                .execute(
                    "UPDATE queued_messages SET delivered_at = ?1
                     WHERE id = ?2 AND job_id = ?3 AND content = ?4
                       AND delivered_at IS NULL
                       AND delivery IN ('passive', 'steer', 'interrupt')",
                    params![now, id.as_str(), job_id.as_str(), content.as_str()],
                )
                .await?;
            Ok(claimed == 1)
        })
    })
    .await
    .map_err(|error| format!("Failed to claim queued message: {error}"))
}

pub(crate) async fn claim_all_for_job_async(
    db: &LocalDb,
    job_id: &str,
) -> Result<Vec<QueuedMessage>, String> {
    claim_for_job_inner(db, job_id, ClaimFilter::All).await
}

/// Return exact rows claimed by a resume to the pending queue when launch
/// preparation fails before their canonical transcript events are stored.
pub(crate) fn restore_claimed(db: &LocalDb, ids: &[String]) -> Result<(), String> {
    let ids = ids.to_vec();
    run_db_blocking(move || async move { restore_claimed_async(db, &ids).await })
}

pub(crate) async fn restore_claimed_async(db: &LocalDb, ids: &[String]) -> Result<(), String> {
    let ids = ids.to_vec();
    db.write(|conn| {
        let ids = ids.clone();
        Box::pin(async move {
            for id in ids {
                conn.execute(
                    "UPDATE queued_messages SET delivered_at = NULL WHERE id = ?1",
                    params![id.as_str()],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("Failed to restore claimed queued messages: {error}"))
}

#[derive(Clone, Copy)]
enum ClaimFilter {
    All,
    ToolBoundary,
}

async fn claim_for_job_inner(
    db: &LocalDb,
    job_id: &str,
    filter: ClaimFilter,
) -> Result<Vec<QueuedMessage>, String> {
    let timing_started = std::time::Instant::now();
    let mode = match filter {
        ClaimFilter::All => "all",
        ClaimFilter::ToolBoundary => "tool_boundary",
    };
    let mut event = crate::resume_timing::ResumeTimingEvent::new("queue_claim_start");
    event.job_id = Some(job_id);
    event.mode = Some(mode);
    event.emit();
    let job_id = job_id.to_string();
    let now = chrono::Utc::now().timestamp();
    let pending = db
        .query_all(
            filter.select_sql(),
            params![job_id.as_str()],
            message_from_row,
        )
        .await
        .map_err(|error| format!("Failed to inspect queued messages: {error}"))?;
    if pending.is_empty() {
        let mut event =
            crate::resume_timing::ResumeTimingEvent::new("queue_claim_end").elapsed(timing_started);
        event.job_id = Some(&job_id);
        event.mode = Some(mode);
        event.count = Some(0);
        event.bytes = Some(0);
        event.emit();
        return Ok(Vec::new());
    }
    db.write(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let select_sql = filter.select_sql();
            let update_sql = filter.update_sql();
            let mut rows = conn.query(&select_sql, params![job_id.as_str()]).await?;
            let mut messages = Vec::new();
            while let Some(row) = rows.next().await? {
                messages.push(message_from_row(&row)?);
            }
            drop(rows);

            if !messages.is_empty() {
                conn.execute(&update_sql, params![now, job_id.as_str()])
                    .await?;
                for msg in messages.iter_mut() {
                    msg.delivered_at = Some(now);
                }
            }
            Ok(messages)
        })
    })
    .await
    .inspect(|messages| {
        let mut event =
            crate::resume_timing::ResumeTimingEvent::new("queue_claim_end").elapsed(timing_started);
        event.job_id = Some(&job_id);
        event.mode = Some(mode);
        event.count = Some(messages.len());
        event.bytes = Some(messages.iter().map(|message| message.content.len()).sum());
        event.emit();
    })
    .map_err(|error| format!("Failed to claim queued messages: {error}"))
}

pub async fn peek_pending_count_for_job_async(db: &LocalDb, job_id: &str) -> Result<usize, String> {
    Ok(list_pending_for_job_async(db, job_id).await?.len())
}

pub(crate) fn peek_waking_pending_count_for_job(
    db: &LocalDb,
    job_id: &str,
) -> Result<usize, String> {
    let job_id = job_id.to_string();
    run_db_blocking(
        move || async move { peek_waking_pending_count_for_job_async(db, &job_id).await },
    )
}

async fn peek_waking_pending_count_for_job_async(
    db: &LocalDb,
    job_id: &str,
) -> Result<usize, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT COUNT(*) FROM queued_messages
                     WHERE job_id = ?1 AND delivered_at IS NULL
                       AND delivery IN ('queue', 'steer', 'interrupt')",
                    params![job_id.as_str()],
                )
                .await?;
            let row = rows.next().await?.ok_or_else(|| {
                cairn_core_base::storage::DbError::Row("missing queued count".to_string())
            })?;
            Ok(row.i64(0)? as usize)
        })
    })
    .await
    .map_err(|error| format!("Failed to count waking queued messages: {error}"))
}

pub(crate) async fn peek_waking_operator_count_for_job_async(
    db: &LocalDb,
    job_id: &str,
) -> Result<usize, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT operator_author_provenance FROM queued_messages
                     WHERE job_id = ?1 AND delivered_at IS NULL
                       AND delivery IN ('queue', 'steer', 'interrupt')",
                    params![job_id.as_str()],
                )
                .await?;
            let mut count = 0;
            while let Some(row) = rows.next().await? {
                if row
                    .opt_text(0)?
                    .as_deref()
                    .and_then(cairn_db::operator_deliveries::author_principal)
                    .is_some()
                {
                    count += 1;
                }
            }
            Ok(count)
        })
    })
    .await
    .map_err(|error| format!("Failed to count operator queued messages: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn migrated_db() -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db("queued-messages.db").await;
        // Operator sends advance job-owned history through the queue insert trigger.
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at)
               VALUES('job-a','p','running',1,1),('job-b','p','running',1,1);",
        )
        .await
        .unwrap();
        db
    }

    #[tokio::test(flavor = "current_thread")]
    async fn answer_receipts_survive_claims_and_are_not_operator_drafts() {
        let db = migrated_db().await;
        let provenance = crate::turns::queries::ResolutionProvenance::new(
            cairn_common::identity::AppearanceTransport::ResourcePatch,
            Some("cairn://p/demo/execution".to_string()),
        );
        let expected = provenance.clone();
        db.write(|conn| {
            let provenance = provenance.clone();
            Box::pin(async move {
                insert_question_answer_conn(
                    conn,
                    "prompt-answer",
                    "job-a",
                    "answer body",
                    Delivery::Steer,
                    1,
                    Some(&provenance),
                )
                .await?;
                // A replay cannot replace the original author or content.
                insert_question_answer_conn(
                    conn,
                    "prompt-answer",
                    "job-a",
                    "changed",
                    Delivery::Steer,
                    2,
                    None,
                )
                .await
            })
        })
        .await
        .unwrap();
        assert!(list_pending_for_job(&db, "job-a").unwrap().is_empty());
        assert!(find_for_job_async(&db, "job-a", "prompt-answer")
            .await
            .unwrap()
            .is_none());
        assert!(!update_content(&db, "prompt-answer", "edited").unwrap());
        assert!(set_delivery(&db, "prompt-answer", Delivery::Interrupt).is_err());
        delete(&db, "prompt-answer").unwrap();
        assert!(enqueue_idempotent(
            &db,
            "job-a",
            "answer body",
            Delivery::Steer,
            "prompt-answer",
        )
        .is_err());

        let messages = claim_steer_for_job_async(&db, "job-a").await.unwrap();
        assert_eq!(messages.len(), 1);
        let message = &messages[0];
        assert_eq!(message.kind, QueuedMessageKind::QuestionAnswer);
        assert_eq!(message.content, "answer body");
        let receipt = message.resolution.as_ref().unwrap();
        assert_eq!(receipt.id.as_deref(), Some(expected.id.as_str()));
        assert_eq!(receipt.actor, expected.actor);
        assert_eq!(receipt.surface, "resource_patch");
        restore_claimed(&db, std::slice::from_ref(&message.id)).unwrap();
        let resumed = claim_all_for_job_async(&db, "job-a").await.unwrap();
        assert_eq!(resumed[0].resolution, message.resolution);
        assert_eq!(resumed[0].render(), message.render());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn empty_tool_boundary_claim_does_not_open_a_write_transaction() {
        let db = migrated_db().await;
        let writes_before = db.write_transaction_count();

        let claimed = claim_steer_for_job_async(&db, "job-a").await.unwrap();

        assert!(claimed.is_empty());
        assert_eq!(db.write_transaction_count(), writes_before);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn enqueue_then_list_returns_pending_in_order() {
        let db = migrated_db().await;
        enqueue_async(&db, "job-a", "first", Delivery::Queue)
            .await
            .unwrap();
        enqueue_async(&db, "job-a", "second", Delivery::Steer)
            .await
            .unwrap();
        enqueue_async(&db, "job-b", "other", Delivery::Queue)
            .await
            .unwrap();

        let pending = list_pending_for_job_async(&db, "job-a").await.unwrap();
        assert_eq!(pending.len(), 2);
        assert_eq!(pending[0].content, "first");
        assert_eq!(pending[1].content, "second");
        assert_eq!(pending[1].delivery, Delivery::Steer);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn request_id_is_idempotent_without_conflating_equal_content() {
        let db = migrated_db().await;
        use cairn_db::operator_deliveries::{AnnotationCommentRange, OperatorSource};
        let actor = cairn_common::identity::PrincipalRef::Machine {
            device_id: "fixture".into(),
        };
        let mut source = OperatorSource {
            text: String::new(),
            generated: "retry me".into(),
            attachment_uris: vec![],
            comment_ranges: Some(vec![AnnotationCommentRange { start: 0, end: 8 }]),
        };
        let send = |id: &str, source: &OperatorSource| {
            enqueue_idempotent_attributed(
                &db,
                "job-a",
                "retry me",
                Delivery::Queue,
                id,
                &actor,
                Some(source),
            )
        };
        let first = send("request-1", &source).unwrap();
        let retry = send("request-1", &source).unwrap();
        source.comment_ranges = None;
        assert!(send("request-1", &source)
            .unwrap_err()
            .contains("source authority"));
        send("request-2", &source).unwrap();

        assert_eq!(retry.id, first.id);
        let pending = list_pending_for_job_async(&db, "job-a").await.unwrap();
        assert_eq!(pending.len(), 2);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn find_reports_a_request_row_pending_or_delivered_and_only_for_its_job() {
        let db = migrated_db().await;
        assert!(find_for_job_async(&db, "job-a", "request-1")
            .await
            .unwrap()
            .is_none());

        enqueue_idempotent(&db, "job-a", "hello", Delivery::Queue, "request-1").unwrap();
        let pending = find_for_job_async(&db, "job-a", "request-1")
            .await
            .unwrap()
            .expect("the enqueued row is found by its request id");
        assert_eq!(pending.delivered_at, None);

        claim_all_for_job_async(&db, "job-a").await.unwrap();
        let delivered = find_for_job_async(&db, "job-a", "request-1")
            .await
            .unwrap()
            .expect("a delivered row is still the record of the send");
        assert!(delivered.delivered_at.is_some());

        assert!(
            find_for_job_async(&db, "job-b", "request-1")
                .await
                .unwrap()
                .is_none(),
            "a request id does not read another job's message"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn tool_boundary_claim_takes_passive_steer_and_interrupt_but_skips_queue() {
        let db = migrated_db().await;
        enqueue_async(&db, "job-a", "q", Delivery::Queue)
            .await
            .unwrap();
        let passive = enqueue_async(&db, "job-a", "p", Delivery::Passive)
            .await
            .unwrap();
        let steer = enqueue_async(&db, "job-a", "s", Delivery::Steer)
            .await
            .unwrap();
        let interrupt = enqueue_async(&db, "job-a", "i", Delivery::Interrupt)
            .await
            .unwrap();

        let claimed = claim_steer_for_job_async(&db, "job-a").await.unwrap();
        assert_eq!(claimed.len(), 3, "tool boundary skips only queue rows");
        assert_eq!(claimed[0].id, passive.id);
        assert_eq!(claimed[1].id, steer.id);
        assert_eq!(claimed[2].id, interrupt.id);
        assert!(claimed.iter().all(|m| m.delivered_at.is_some()));

        // The queue row is still pending and claimable by the resume sweep.
        let remaining = list_pending_for_job_async(&db, "job-a").await.unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].content, "q");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn claim_all_sweeps_steer_and_queue_and_is_idempotent() {
        let db = migrated_db().await;
        enqueue_async(&db, "job-a", "q", Delivery::Queue)
            .await
            .unwrap();
        enqueue_async(&db, "job-a", "s", Delivery::Steer)
            .await
            .unwrap();

        let claimed = claim_all_for_job_async(&db, "job-a").await.unwrap();
        assert_eq!(claimed.len(), 2, "resume sweep takes everything pending");
        assert!(claimed.iter().all(|m| m.delivered_at.is_some()));

        let again = claim_all_for_job_async(&db, "job-a").await.unwrap();
        assert!(again.is_empty(), "delivered rows are not re-claimed");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn update_set_delivery_and_delete_affect_only_pending() {
        let db = migrated_db().await;
        let m = enqueue_async(&db, "job-a", "orig", Delivery::Queue)
            .await
            .unwrap();

        assert!(update_content(&db, &m.id, "edited").unwrap());
        set_delivery(&db, &m.id, Delivery::Steer).unwrap();
        let pending = list_pending_for_job_async(&db, "job-a").await.unwrap();
        assert_eq!(pending[0].content, "edited");
        assert_eq!(pending[0].delivery, Delivery::Steer);

        delete(&db, &m.id).unwrap();
        let pending = list_pending_for_job_async(&db, "job-a").await.unwrap();
        assert!(pending.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn update_reports_when_delivery_wins_the_race() {
        let db = migrated_db().await;
        let m = enqueue_async(&db, "job-a", "original", Delivery::Interrupt)
            .await
            .unwrap();
        claim_all_for_job_async(&db, "job-a").await.unwrap();

        assert!(!update_content(&db, &m.id, "revision").unwrap());
        let stored = db
            .query_one(
                "SELECT content FROM queued_messages WHERE id = ?1",
                params![m.id.as_str()],
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(stored, "original");
    }

    /// The composer deletes from a list it read a moment ago, so a delete can
    /// always reach a row the child claimed in between. A claimed message has
    /// been said — the child read it — and this row is the only record that a
    /// human authored it, so the late withdrawal must not erase it. Driven
    /// through the real claim, since the race under test is the claim's own.
    #[tokio::test(flavor = "current_thread")]
    async fn a_delete_racing_the_claim_does_not_erase_a_delivered_message() {
        let db = migrated_db().await;
        let m = enqueue_async(
            &db,
            "job-a",
            "also ship the trusted producer",
            Delivery::Queue,
        )
        .await
        .unwrap();
        claim_all_for_job_async(&db, "job-a").await.unwrap();

        delete(&db, &m.id).unwrap();

        let surviving = db
            .query_one(
                "SELECT COUNT(*) FROM queued_messages WHERE id = ?1",
                params![m.id.as_str()],
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(
            surviving, 1,
            "a message the child has already read stays on the record"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn peek_count_matches_pending() {
        let db = migrated_db().await;
        enqueue_async(&db, "job-a", "a", Delivery::Queue)
            .await
            .unwrap();
        enqueue_async(&db, "job-a", "b", Delivery::Steer)
            .await
            .unwrap();
        enqueue_async(&db, "job-a", "c", Delivery::Passive)
            .await
            .unwrap();
        assert_eq!(
            peek_pending_count_for_job_async(&db, "job-a")
                .await
                .unwrap(),
            3
        );
        assert_eq!(
            peek_waking_pending_count_for_job_async(&db, "job-a")
                .await
                .unwrap(),
            2,
            "passive rows do not wake idle jobs"
        );
        claim_all_for_job_async(&db, "job-a").await.unwrap();
        assert_eq!(
            peek_pending_count_for_job_async(&db, "job-a")
                .await
                .unwrap(),
            0
        );
    }
}
