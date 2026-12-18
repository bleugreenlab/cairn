//! Immutable operator source and its exact carrying event boundary.
//!
//! Writers call this inside the event transaction. Source snapshots are captured
//! at trusted ingestion, never reconstructed from a provider's user-shaped frame.
use crate::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::params;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// The visible wake carrier; agent-only attention receipts are not chat hits.
pub(crate) const VISIBLE_ATTENTION_CARRIER: &str = "attention:briefing";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnnotationCommentRange {
    pub start: usize,
    pub end: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OperatorSource {
    pub text: String,
    pub generated: String,
    pub attachment_uris: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment_ranges: Option<Vec<AnnotationCommentRange>>,
}

impl OperatorSource {
    pub fn compose(&self) -> String {
        [&self.text, &self.generated]
            .into_iter()
            .filter(|part| !part.is_empty())
            .cloned()
            .collect::<Vec<_>>()
            .join("\n\n")
    }

    fn comments(&self) -> Result<impl Iterator<Item = &str>, String> {
        let ranges = self.comment_ranges.as_deref().unwrap_or_default();
        let mut previous_end = 0;
        for range in ranges {
            if range.start < previous_end
                || range.start >= range.end
                || self.generated.get(range.start..range.end).is_none()
            {
                return Err("invalid operator annotation comment range".into());
            }
            previous_end = range.end;
        }
        Ok(ranges
            .iter()
            .map(|range| &self.generated[range.start..range.end]))
    }

    pub fn validate_content(&self, content: &str) -> Result<(), String> {
        let _ = self.comments()?;
        if self.compose() != content {
            return Err("operator source does not match delivered content".into());
        }
        for uri in &self.attachment_uris {
            if !uri.starts_with("cairn://") || cairn_uri::parse_uri(uri).is_none() {
                return Err("operator attachment must name a durable Cairn object".into());
            }
        }
        Ok(())
    }

    /// The composer attests the meaning of the ranges; this checks their bytes
    /// against the exact delivered composition, not the rendered Markdown.
    pub fn authored_text(&self, content: &str) -> Result<String, String> {
        self.validate_content(content)?;
        Ok(std::iter::once(self.text.as_str())
            .chain(self.comments()?)
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join("\n\n"))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperatorDelivery {
    pub id: String,
    pub job_id: String,
    pub source_queue_id: Option<String>,
    pub source_payload: String,
    pub author_provenance: String,
    pub event_id: String,
    pub item_ordinal: i64,
    pub run_id: String,
    pub session_id: Option<String>,
    pub turn_id: Option<String>,
    pub delivery_order: i64,
    pub current_revision: i64,
    pub provider_checkpoint: Option<String>,
    pub created_at: i64,
}

/// Parse shipment-time authenticated ownership, never display-name attribution.
pub fn author_principal(provenance: &str) -> Option<cairn_common::identity::PrincipalRef> {
    let value: serde_json::Value = serde_json::from_str(provenance).ok()?;
    if value.get("kind")?.as_str()? != "operator" {
        return None;
    }
    let principal: cairn_common::identity::PrincipalRef =
        serde_json::from_value(value.get("principal")?.clone()).ok()?;
    matches!(
        principal,
        cairn_common::identity::PrincipalRef::Human { .. }
            | cairn_common::identity::PrincipalRef::Machine { .. }
    )
    .then_some(principal)
}

impl OperatorDelivery {
    pub fn is_owned_by(&self, actor: &cairn_common::identity::PrincipalRef) -> bool {
        author_principal(&self.author_provenance).as_ref() == Some(actor)
    }

    /// Corrupt or unknown provider metadata is absence, never permission to rewind.
    pub fn checkpoint<T: serde::de::DeserializeOwned>(&self) -> Option<T> {
        self.provider_checkpoint
            .as_deref()
            .and_then(|json| serde_json::from_str(json).ok())
    }
}

/// Bind typed provider metadata to this exact physical revision. A conflicting
/// second observation cannot silently replace an already bound checkpoint.
/// Generic serde keeps the storage crate below the provider implementation.
pub async fn set_provider_checkpoint_conn<T: Serialize>(
    conn: &TrackedConnection,
    delivery_id: &str,
    expected_revision: i64,
    checkpoint: &T,
) -> DbResult<bool> {
    let json =
        serde_json::to_string(checkpoint).map_err(|error| DbError::Row(error.to_string()))?;
    Ok(conn
        .execute(
            "UPDATE operator_deliveries SET provider_checkpoint = ?3
         WHERE id = ?1 AND current_revision = ?2
           AND (provider_checkpoint IS NULL OR provider_checkpoint = ?3)",
            params![delivery_id, expected_revision, json.as_str()],
        )
        .await?
        == 1)
}

const COLUMNS: &str = "id, job_id, source_queue_id, source_payload, author_provenance,
 event_id, item_ordinal, run_id, session_id, turn_id, delivery_order,
 current_revision, provider_checkpoint, created_at";

fn from_row(row: &crate::turso::Row) -> DbResult<OperatorDelivery> {
    Ok(OperatorDelivery {
        id: row.text(0)?,
        job_id: row.text(1)?,
        source_queue_id: row.opt_text(2)?,
        source_payload: row.text(3)?,
        author_provenance: row.text(4)?,
        event_id: row.text(5)?,
        item_ordinal: row.i64(6)?,
        run_id: row.text(7)?,
        session_id: row.opt_text(8)?,
        turn_id: row.opt_text(9)?,
        delivery_order: row.i64(10)?,
        current_revision: row.i64(11)?,
        provider_checkpoint: row.opt_text(12)?,
        created_at: row.i64(13)?,
    })
}

/// Load the sparse ledger once per rebuild, not once per event. On a live
/// drain the carrier's unique key prefix narrows this to its own items.
pub(crate) async fn search_deliveries(
    db: &LocalDb,
    event_id: Option<&str>,
) -> DbResult<HashMap<String, Vec<OperatorDelivery>>> {
    let event_id = event_id.map(str::to_owned);
    db.read(move |conn| {
        Box::pin(async move {
            let mut schema = conn.query(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'operator_deliveries'",
                (),
            ).await?;
            if schema.next().await?.is_none() {
                return Ok(HashMap::new());
            }
            drop(schema);
            let select = format!("SELECT {COLUMNS} FROM operator_deliveries");
            let mut rows = match event_id {
                Some(id) => {
                    conn.query(
                        &format!("{select} WHERE event_id = ?1 ORDER BY item_ordinal"),
                        params![id],
                    )
                    .await?
                }
                None => {
                    conn.query(&format!("{select} ORDER BY event_id, item_ordinal"), ())
                        .await?
                }
            };
            let mut deliveries = HashMap::<String, Vec<_>>::new();
            while let Some(row) = rows.next().await? {
                let delivery = match from_row(&row) {
                    Ok(delivery) => delivery,
                    Err(error) => {
                        log::warn!("skipping malformed authored search ledger row: {error}");
                        continue;
                    }
                };
                deliveries
                    .entry(delivery.event_id.clone())
                    .or_default()
                    .push(delivery);
            }
            Ok(deliveries)
        })
    })
    .await
}

/// Match only the physical delivery's own item, with the same byte validation
/// as ingestion. Other items in a wake never contribute text to the projection.
pub(crate) fn authored_event_text(
    event: &crate::models::Event,
    job_id: Option<&str>,
    data: &serde_json::Value,
    deliveries: &[OperatorDelivery],
) -> Option<String> {
    if event.parent_tool_use_id.is_some() {
        return None;
    }
    let texts: Vec<_> = deliveries
        .iter()
        .filter_map(|delivery| {
            author_principal(&delivery.author_provenance)?;
            if Some(delivery.job_id.as_str()) != job_id
                || delivery.event_id != event.id
                || delivery.run_id != event.run_id
                || delivery.session_id != event.session_id
                || delivery.turn_id != event.turn_id
            {
                return None;
            }
            let source: OperatorSource = serde_json::from_str(&delivery.source_payload).ok()?;
            let content = match event.event_type.as_str() {
                "user" if delivery.item_ordinal == 0 => data.get("content")?.as_str()?,
                VISIBLE_ATTENTION_CARRIER => {
                    let ordinal = usize::try_from(delivery.item_ordinal).ok()?;
                    let item = data
                        .get("raw")?
                        .get("delivery_items")?
                        .as_array()?
                        .get(ordinal)?;
                    if item.get("event_type")?.as_str()? != "user" {
                        return None;
                    }
                    let rendered = item.get("content")?.as_str()?;
                    if item.get("operator_message_id")?.as_str()? != delivery.id {
                        return None;
                    }
                    let range: AnnotationCommentRange =
                        serde_json::from_value(item.get("operator_content_range")?.clone()).ok()?;
                    rendered.get(range.start..range.end)?
                }
                _ => return None,
            };
            source
                .authored_text(content)
                .ok()
                .filter(|text| !text.is_empty())
        })
        .collect();
    (!texts.is_empty()).then(|| texts.join("\n\n"))
}

/// Record a complete trusted source at a carrying boundary. Ordering is allocated
/// under the caller's write transaction, across every session and run of the job.
/// Replaying the same identity is allowed only for the identical immutable source.
pub async fn record_conn(conn: &TrackedConnection, delivery: &OperatorDelivery) -> DbResult<()> {
    let mut rows = conn
        .query(
            &format!("SELECT {COLUMNS} FROM operator_deliveries WHERE id = ?1"),
            params![delivery.id.as_str()],
        )
        .await?;
    if let Some(row) = rows.next().await? {
        let prior = from_row(&row)?;
        if prior.job_id != delivery.job_id
            || prior.source_queue_id != delivery.source_queue_id
            || prior.source_payload != delivery.source_payload
            || prior.author_provenance != delivery.author_provenance
            || prior.event_id != delivery.event_id
            || prior.item_ordinal != delivery.item_ordinal
            || prior.run_id != delivery.run_id
            || prior.session_id != delivery.session_id
            || prior.turn_id != delivery.turn_id
        {
            return Err(DbError::Row(
                "operator delivery identity reused with different source".into(),
            ));
        }
        return Ok(());
    }
    drop(rows);
    // ORDER BY uses the (job_id, delivery_order) key rather than scanning MAX.
    let mut rows = conn
        .query(
            "SELECT delivery_order FROM operator_deliveries WHERE job_id = ?1
         ORDER BY delivery_order DESC LIMIT 1",
            params![delivery.job_id.as_str()],
        )
        .await?;
    let order = match rows.next().await? {
        Some(row) => row.i64(0)? + 1,
        None => 1,
    };
    drop(rows);
    conn.execute(
        "INSERT INTO operator_deliveries
         (id, job_id, source_queue_id, source_payload, author_provenance, event_id,
          item_ordinal, run_id, session_id, turn_id, delivery_order, current_revision,
          provider_checkpoint, created_at)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,0,?12,?13)",
        params![
            delivery.id.as_str(),
            delivery.job_id.as_str(),
            delivery.source_queue_id.as_deref(),
            delivery.source_payload.as_str(),
            delivery.author_provenance.as_str(),
            delivery.event_id.as_str(),
            delivery.item_ordinal,
            delivery.run_id.as_str(),
            delivery.session_id.as_deref(),
            delivery.turn_id.as_deref(),
            order,
            delivery.provider_checkpoint.as_deref(),
            delivery.created_at
        ],
    )
    .await?;
    Ok(())
}

/// Install the corrected physical revision under the replacement owner's
/// transaction. The prior source is never overwritten; the operation records
/// the logical predecessor relationship.
#[allow(clippy::too_many_arguments)]
pub async fn record_replacement_conn(
    conn: &TrackedConnection,
    target: &OperatorDelivery,
    replacement_id: &str,
    event_id: &str,
    run_id: &str,
    session_id: &str,
    turn_id: &str,
    source_payload: &str,
    created_at: i64,
) -> DbResult<OperatorDelivery> {
    let revision = target
        .current_revision
        .checked_add(1)
        .ok_or_else(|| DbError::Row("operator delivery revision overflow".into()))?;
    let delivery = OperatorDelivery {
        id: replacement_id.to_string(),
        job_id: target.job_id.clone(),
        source_queue_id: None,
        source_payload: source_payload.to_string(),
        author_provenance: target.author_provenance.clone(),
        event_id: event_id.to_string(),
        item_ordinal: 0,
        run_id: run_id.to_string(),
        session_id: Some(session_id.to_string()),
        turn_id: Some(turn_id.to_string()),
        delivery_order: 0,
        current_revision: revision,
        provider_checkpoint: None,
        created_at,
    };
    record_conn(conn, &delivery).await?;
    conn.execute(
        "UPDATE operator_deliveries SET current_revision = ?2 WHERE id = ?1",
        params![replacement_id, revision],
    )
    .await?;
    let mut rows = conn
        .query(
            &format!("SELECT {COLUMNS} FROM operator_deliveries WHERE id = ?1"),
            params![replacement_id],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| from_row(&row))
        .transpose()?
        .ok_or_else(|| DbError::Row("replacement delivery not recorded".into()))
}

/// Load the exact immutable delivery referenced by a retained replacement draft.
pub async fn by_id_conn(
    conn: &TrackedConnection,
    delivery_id: &str,
) -> DbResult<Option<OperatorDelivery>> {
    let mut rows = conn
        .query(
            &format!("SELECT {COLUMNS} FROM operator_deliveries WHERE id = ?1"),
            params![delivery_id],
        )
        .await?;
    rows.next().await?.map(|row| from_row(&row)).transpose()
}

/// The newest recorded delivery. Eligibility must also be revalidated under the
/// replacement transaction's launch authority; this is not an admission token.
pub async fn latest_conn(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<Option<OperatorDelivery>> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT {COLUMNS} FROM operator_deliveries WHERE job_id = ?1
                  ORDER BY delivery_order DESC LIMIT 1"
            ),
            params![job_id],
        )
        .await?;
    rows.next().await?.map(|row| from_row(&row)).transpose()
}

/// The job's deliveries ordered after `delivery_order`, oldest first.
pub async fn after_conn(
    conn: &TrackedConnection,
    job_id: &str,
    delivery_order: i64,
) -> DbResult<Vec<OperatorDelivery>> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT {COLUMNS} FROM operator_deliveries WHERE job_id = ?1 AND delivery_order > ?2
                  ORDER BY delivery_order"
            ),
            params![job_id, delivery_order],
        )
        .await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(from_row(&row)?);
    }
    Ok(out)
}

pub async fn latest(db: &LocalDb, job_id: &str) -> DbResult<Option<OperatorDelivery>> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move { latest_conn(conn, &job_id).await })
    })
    .await
}

/// Join only a shipment-era, explicitly operator-authored queue source. An old
/// queue row or a forged user frame cannot manufacture an editable delivery.
pub async fn record_queued_event_conn(
    conn: &TrackedConnection,
    queue_id: &str,
    event_id: &str,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT q.job_id, q.operator_source_payload, q.operator_author_provenance,
                e.run_id, e.session_id, e.turn_id, e.created_at
         FROM queued_messages q JOIN events e ON e.id = ?2
         JOIN runs r ON r.id = e.run_id AND r.job_id = q.job_id
         WHERE q.id = ?1 AND q.kind = 'operator' AND q.delivered_at IS NOT NULL
           AND q.operator_source_payload IS NOT NULL
           AND q.operator_author_provenance IS NOT NULL",
            params![queue_id, event_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(());
    };
    let delivery = OperatorDelivery {
        id: queue_id.to_string(),
        job_id: row.text(0)?,
        source_queue_id: Some(queue_id.to_string()),
        source_payload: row.text(1)?,
        author_provenance: row.text(2)?,
        event_id: event_id.to_string(),
        item_ordinal: 0,
        run_id: row.text(3)?,
        session_id: row.opt_text(4)?,
        turn_id: row.opt_text(5)?,
        delivery_order: 0,
        current_revision: 0,
        provider_checkpoint: None,
        created_at: row.i64(6)?,
    };
    drop(rows);
    record_conn(conn, &delivery).await
}

/// Record the individual thread inputs a push bundle carried: the operator's,
/// complete, and a person's nobody verified, incomplete (its row says so; no
/// principal or source is inferred here). Ordinals
/// address the original push order, including non-operator items. The delivered
/// receipt check prevents a superseded generation from acquiring a ledger row.
pub async fn record_push_event_conn(
    conn: &TrackedConnection,
    push_id: &str,
    event_id: &str,
    item_ordinal: i64,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT p.key, r.job_id, e.run_id, e.session_id, e.turn_id, e.created_at
         FROM attention_pushes p JOIN events e ON e.id = ?2
         JOIN runs r ON r.id = e.run_id AND r.job_id = p.recipient
         WHERE p.id = ?1 AND p.delivered_event_id = e.id",
            params![push_id, event_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(());
    };
    let key = row.text(0)?;
    let Some(source_id) = crate::push_keys::input_message_id_from_key(&key) else {
        return Ok(());
    };
    let (job_id, run_id, session_id, turn_id, created_at) = (
        row.text(1)?,
        row.text(2)?,
        row.opt_text(3)?,
        row.opt_text(4)?,
        row.i64(5)?,
    );
    drop(rows);
    let mut rows = conn
        .query(
            "SELECT operator_source_payload, operator_author_provenance FROM messages
         WHERE id = ?1 AND operator_job_id = ?2
           AND operator_source_payload IS NOT NULL AND operator_author_provenance IS NOT NULL",
            params![source_id, job_id.as_str()],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(());
    };
    let delivery = OperatorDelivery {
        id: source_id.to_string(),
        job_id,
        source_queue_id: None,
        source_payload: row.text(0)?,
        author_provenance: row.text(1)?,
        event_id: event_id.to_string(),
        item_ordinal,
        run_id,
        session_id,
        turn_id,
        delivery_order: 0,
        current_revision: 0,
        provider_checkpoint: None,
        created_at,
    };
    drop(rows);
    record_thread_source_conn(conn, &delivery).await
}

/// Record the thread message a launch carried as its own `user` event: a
/// thread's opening, delivered by a job's first launch rather than a push. The
/// carrier must be a top-level `user` event on a run of the message's job, with
/// the push path's authorization: the `messages` row bound to that job. Its
/// stored content must equal the message's byte for byte, so a launch that
/// framed the text records nothing and the message stays unedited.
pub async fn record_thread_event_conn(
    conn: &TrackedConnection,
    message_id: &str,
    event_id: &str,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT r.job_id, e.run_id, e.session_id, e.turn_id, e.created_at, e.data, m.content,
                m.operator_source_payload, m.operator_author_provenance
         FROM events e JOIN runs r ON r.id = e.run_id
         JOIN messages m ON m.id = ?1 AND m.operator_job_id = r.job_id
         WHERE e.id = ?2 AND e.event_type = 'user' AND e.parent_tool_use_id IS NULL
           AND m.operator_source_payload IS NOT NULL AND m.operator_author_provenance IS NOT NULL",
            params![message_id, event_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(());
    };
    let carried = serde_json::from_str::<serde_json::Value>(&row.text(5)?)
        .ok()
        .and_then(|data| data.get("content")?.as_str().map(str::to_owned));
    if carried.as_deref() != Some(row.text(6)?.as_str()) {
        log::warn!(
            "thread message {message_id} was carried by event {event_id} as other text; it has no editable delivery"
        );
        return Ok(());
    }
    let delivery = OperatorDelivery {
        id: message_id.to_string(),
        job_id: row.text(0)?,
        source_queue_id: None,
        source_payload: row.text(7)?,
        author_provenance: row.text(8)?,
        event_id: event_id.to_string(),
        item_ordinal: 0,
        run_id: row.text(1)?,
        session_id: row.opt_text(2)?,
        turn_id: row.opt_text(3)?,
        delivery_order: 0,
        current_revision: 0,
        provider_checkpoint: None,
        created_at: row.i64(4)?,
    };
    drop(rows);
    record_thread_source_conn(conn, &delivery).await
}

/// Record a thread message's delivery. A thread message is one input, but a
/// wake whose receipts did not settle can carry it to the agent again; the
/// first carrier keeps the delivery and a later one with the same job, source
/// and provenance is a logged no-op. A second carrier of a delivery a
/// replacement has taken as its target or revision, or any other reuse of the
/// id, is an error.
async fn record_thread_source_conn(
    conn: &TrackedConnection,
    delivery: &OperatorDelivery,
) -> DbResult<()> {
    let Some(prior) = by_id_conn(conn, &delivery.id).await? else {
        return record_conn(conn, delivery).await;
    };
    if prior.event_id == delivery.event_id {
        return record_conn(conn, delivery).await;
    }
    let mut rows = conn
        .query(
            "SELECT 1 FROM message_replacements WHERE target_delivery_id = ?1 LIMIT 1",
            params![delivery.id.as_str()],
        )
        .await?;
    let replaced = rows.next().await?.is_some();
    drop(rows);
    if prior.job_id == delivery.job_id
        && prior.source_queue_id.is_none()
        && prior.source_payload == delivery.source_payload
        && prior.author_provenance == delivery.author_provenance
        && prior.current_revision == 0
        && !replaced
    {
        log::warn!(
            "thread message {} was carried again by event {}; its delivery stays on event {}",
            delivery.id,
            delivery.event_id,
            prior.event_id
        );
        return Ok(());
    }
    Err(DbError::Row(
        "thread message delivery identity reused with different source".into(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn comment_ranges_extract_only_exact_delivered_bytes() {
        let quote = "> répété with nearby quote context\n\n";
        let comment = "répété";
        let start = quote.len();
        let end = start + comment.len();
        let mut source = OperatorSource {
            text: "prose".into(),
            generated: format!("{quote}{comment}"),
            attachment_uris: vec![],
            comment_ranges: Some(vec![AnnotationCommentRange { start, end }]),
        };
        assert_eq!(
            source.authored_text(&source.compose()).unwrap(),
            "prose\n\nrépété"
        );
        assert!(source.authored_text("prose\n\nother framing").is_err());

        for (start, end) in [(start, end + 1), (start + 2, end), (end, end), (end, start)] {
            source.comment_ranges = Some(vec![AnnotationCommentRange { start, end }]);
            assert!(source.authored_text(&source.compose()).is_err());
        }
        source.comment_ranges = Some(vec![
            AnnotationCommentRange { start, end },
            AnnotationCommentRange { start: 0, end: 1 },
        ]);
        assert!(source.authored_text(&source.compose()).is_err());
        for ranges in [None, Some(vec![])] {
            source.comment_ranges = ranges;
            assert_eq!(source.authored_text(&source.compose()).unwrap(), "prose");
        }
    }

    #[test]
    fn authored_attention_requires_the_bound_item_and_excludes_other_items() {
        let source = OperatorSource {
            text: "literal prose".into(),
            generated: String::new(),
            attachment_uris: vec![],
            comment_ranges: None,
        };
        let event = crate::storage::events::reconstruct_fixture::make_event(
            "carrier",
            VISIBLE_ATTENTION_CARRIER,
            "{}",
            None,
            None,
            None,
            None,
        );
        let mut delivery = OperatorDelivery {
            id: "operator-message".into(),
            job_id: "job".into(),
            source_queue_id: None,
            source_payload: serde_json::to_string(&source).unwrap(),
            author_provenance: serde_json::json!({
                "kind": "operator",
                "principal": cairn_common::identity::PrincipalRef::Machine { device_id: "fixture".into() }
            }).to_string(),
            event_id: event.id.clone(),
            item_ordinal: 1,
            run_id: event.run_id.clone(),
            session_id: None,
            turn_id: None,
            delivery_order: 1,
            current_revision: 0,
            provider_checkpoint: None,
            created_at: 1,
        };
        let frames = "préfix: ";
        let composition = source.compose();
        let mut data = serde_json::json!({
            "content": "combined wake",
            "raw": { "delivery_items": [
                { "event_type": "system:message", "content": "machine notice" },
                { "event_type": "user",
                  "content": format!("{frames}{composition}\nfooter"),
                  "operator_message_id": delivery.id,
                  "operator_content_range": { "start": frames.len(), "end": frames.len() + composition.len() } },
                { "event_type": "user", "content": "another author's item" },
            ] }
        });
        let extract = |event: &crate::models::Event,
                       data: &serde_json::Value,
                       delivery: &OperatorDelivery| {
            authored_event_text(event, Some("job"), data, std::slice::from_ref(delivery))
        };
        assert_eq!(
            extract(&event, &data, &delivery).as_deref(),
            Some("literal prose")
        );
        for wrong_ordinal in [0, 2, 3] {
            delivery.item_ordinal = wrong_ordinal;
            assert_eq!(extract(&event, &data, &delivery), None);
        }
        delivery.item_ordinal = 1;
        data["raw"]["delivery_items"][1]["operator_content_range"]["start"] = 2.into();
        assert_eq!(extract(&event, &data, &delivery), None);
        assert!(authored_event_text(&event, Some("job"), &data, &[]).is_none());
    }

    #[test]
    fn authenticated_ownership_and_structured_source_are_not_inferred() {
        use cairn_common::identity::PrincipalRef;
        let actor = PrincipalRef::Machine {
            device_id: "fixture".into(),
        };
        let provenance = serde_json::json!({"kind":"operator","principal":actor}).to_string();
        assert_eq!(author_principal(&provenance), Some(actor.clone()));
        assert_eq!(
            author_principal(r#"{"kind":"operator","name":"Human"}"#),
            None
        );
        assert_eq!(
            author_principal(
                r#"{"kind":"operator","principal":{"kind":"machine","device_id":""}}"#
            ),
            None
        );
        let source = OperatorSource {
            text: "**literal**".into(),
            generated: "![Pasted image](cairn://p/CAIRN/1/images/1)".into(),
            attachment_uris: vec!["cairn://p/CAIRN/1/images/1".into()],
            comment_ranges: None,
        };
        assert!(source.validate_content(&source.compose()).is_ok());
        assert!(source.validate_content("**literal**").is_err());
        let mut edited: OperatorSource =
            serde_json::from_str(&serde_json::to_string(&source).unwrap()).unwrap();
        edited.text = "corrected".into();
        assert_eq!(edited.generated, source.generated);
        assert_eq!(edited.attachment_uris, source.attachment_uris);
        assert_eq!(
            edited.compose(),
            "corrected\n\n![Pasted image](cairn://p/CAIRN/1/images/1)"
        );
        assert!(serde_json::from_str::<OperatorSource>(r#"{"text":"legacy"}"#).is_err());
    }

    #[tokio::test]
    async fn trusted_sources_order_individual_deliveries_without_backfill() {
        // Exercise the real migration against only its parent/source tables,
        // rather than paying for every unrelated application migration.
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("operator-ledger.db"))
            .await
            .unwrap();
        db.execute_batch(
            "CREATE TABLE projects (id TEXT PRIMARY KEY,workspace_id TEXT,name TEXT,key TEXT,
                repo_path TEXT,created_at INTEGER,updated_at INTEGER);
             CREATE TABLE jobs (id TEXT PRIMARY KEY,project_id TEXT,node_name TEXT,uri_segment TEXT,
                status TEXT,created_at INTEGER,updated_at INTEGER);
             CREATE TABLE runs (id TEXT PRIMARY KEY,project_id TEXT,job_id TEXT,status TEXT,
                created_at INTEGER,updated_at INTEGER);
             CREATE TABLE events (id TEXT PRIMARY KEY,run_id TEXT,session_id TEXT,turn_id TEXT,
                sequence INTEGER,timestamp INTEGER,event_type TEXT,data TEXT,created_at INTEGER,
                parent_tool_use_id TEXT);
             CREATE TABLE message_replacements (id TEXT PRIMARY KEY,target_delivery_id TEXT);
             CREATE TABLE queued_messages (id TEXT PRIMARY KEY,job_id TEXT,content TEXT,
                delivery TEXT,created_at INTEGER,delivered_at INTEGER,kind TEXT DEFAULT 'operator');
             CREATE TABLE messages (id TEXT PRIMARY KEY,channel_type TEXT,channel_id TEXT,
                sender_name TEXT,content TEXT,created_at INTEGER);
             CREATE TABLE attention_pushes (id TEXT PRIMARY KEY,recipient TEXT,content_ref TEXT,
                wake TEXT,boundary TEXT,key TEXT,created_at INTEGER,delivered_event_id TEXT);",
        )
        .await
        .unwrap();
        let migration = crate::storage::TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == "operator_deliveries")
            .unwrap();
        db.execute_batch(migration.sql()).await.unwrap();
        db.write(|conn| Box::pin(async move {
            conn.execute("INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
                VALUES ('p','default','P','p','/tmp/p',1,1)", ()).await?;
            conn.execute("INSERT INTO jobs (id,project_id,node_name,uri_segment,status,created_at,updated_at)
                VALUES ('j','p','builder','builder','running',1,1)", ()).await?;
            conn.execute("INSERT INTO runs (id,project_id,job_id,status,created_at,updated_at)
                VALUES ('r','p','j','live',1,1),('r2','p','j','live',1,1)", ()).await?;
            conn.execute("INSERT INTO events (id,run_id,sequence,timestamp,event_type,data,created_at)
                VALUES ('e','r',1,1,'user','{}',1),('e2','r2',1,1,'user','{}',1),
                       ('bundle','r2',2,1,'system:message','{}',1)", ()).await?;
            conn.execute("INSERT INTO queued_messages (id,job_id,content,delivery,created_at,delivered_at,
                    operator_source_payload,operator_author_provenance)
                VALUES ('q','j','**literal** ![x](cairn:image)','queue',1,1,
                    '{\"text\":\"**literal** ![x](cairn:image)\",\"generated\":\"\",\"attachmentUris\":[]}','{\"kind\":\"operator\",\"principal\":{\"kind\":\"machine\",\"device_id\":\"fixture\"}}')", ()).await?;
            conn.execute("INSERT INTO queued_messages (id,job_id,content,delivery,created_at,delivered_at)
                VALUES ('historical','j','old','queue',1,1)", ()).await?;
            record_queued_event_conn(conn, "historical", "e").await?;
            assert!(latest_conn(conn, "j").await?.is_none());
            record_queued_event_conn(conn, "q", "e").await?;
            record_queued_event_conn(conn, "q", "e").await?;
            let first = latest_conn(conn, "j").await?.unwrap();
            assert_eq!(first.delivery_order, 1);
            assert_eq!(first.item_ordinal, 0);
            assert!(first.source_payload.contains("**literal** ![x](cairn:image)"));
            conn.execute("INSERT INTO messages (id,channel_type,channel_id,sender_name,content,created_at,
                    operator_job_id,operator_source_payload,operator_author_provenance)
                VALUES ('m','thread','thread','Human','thread text',1,'j',
                        '{\"text\":\"thread text\",\"generated\":\"\",\"attachmentUris\":[]}','{\"kind\":\"operator\",\"principal\":{\"kind\":\"machine\",\"device_id\":\"fixture\"}}')", ()).await?;
            conn.execute("INSERT INTO attention_pushes (id,recipient,content_ref,wake,boundary,key,created_at,delivered_event_id)
                VALUES ('push','j','ref','passive','event','direct:carrier:operator_message:m',1,'bundle'),
                       ('peer','j','ref','passive','event','direct:peer',1,'bundle')", ()).await?;
            record_push_event_conn(conn, "peer", "bundle", 0).await?;
            record_push_event_conn(conn, "push", "bundle", 1).await?;
            let second = latest_conn(conn, "j").await?.unwrap();
            assert_eq!(second.id, "m");
            assert_eq!(second.delivery_order, 2);
            assert_eq!(second.item_ordinal, 1);
            assert_eq!(second.run_id, "r2");
            assert!(second.source_queue_id.is_none());
            assert_eq!(by_id_conn(conn, &first.id).await?.unwrap().id, first.id);
            assert_eq!(by_id_conn(conn, &second.id).await?.unwrap().item_ordinal, 1);
            assert!(by_id_conn(conn, "missing").await?.is_none());
            let third = record_replacement_conn(conn, &second, "edit", "corrected",
                "r2", "s2", "t2", "{\"text\":\"corrected\"}", 2).await?;
            assert_eq!(third.current_revision, 1);
            assert_eq!(third.delivery_order, 3);
            assert_eq!(third.author_provenance, second.author_provenance);
            let checkpoint = serde_json::json!({"provider": "test", "conversation": "c"});
            assert!(set_provider_checkpoint_conn(conn, &third.id, 1, &checkpoint).await?);
            assert!(!set_provider_checkpoint_conn(conn, &third.id, 0, &checkpoint).await?);
            assert!(!set_provider_checkpoint_conn(conn, &third.id, 1, &serde_json::json!({})).await?);
            let bound = latest_conn(conn, "j").await?.unwrap();
            assert_eq!(by_id_conn(conn, &third.id).await?.unwrap().current_revision, 1);
            assert_eq!(bound.checkpoint::<serde_json::Value>(), Some(checkpoint));
            conn.execute("INSERT INTO queued_messages (id,job_id,content,delivery,created_at,delivered_at,
                operator_source_payload,operator_author_provenance)
                VALUES ('incomplete','j','newest','queue',1,1,'{}','{\"kind\":\"unverified\"}')", ()).await?;
            record_queued_event_conn(conn, "incomplete", "e2").await?;
            let newest = latest_conn(conn, "j").await?.unwrap();
            assert_eq!(newest.id, "incomplete");
            assert!(author_principal(&newest.author_provenance).is_none());
            assert!(serde_json::from_str::<OperatorSource>(&newest.source_payload).is_err());
            let mut changed = first;
            changed.source_payload = "{}".into();
            assert!(record_conn(conn, &changed).await.is_err());

            // A thread message a launch carried on its own `user` event.
            let operator = r#"{"kind":"operator","principal":{"kind":"machine","device_id":"fixture"}}"#;
            for (id, job, content, payload, provenance) in [
                ("open", "j", "opening", r#"{"text":"opening","generated":"","attachmentUris":[]}"#, operator),
                ("pushed", "j", "pushed text", r#"{"text":"pushed text","generated":"","attachmentUris":[]}"#, operator),
                ("foreign", "elsewhere", "opening", r#"{"text":"opening","generated":"","attachmentUris":[]}"#, operator),
                ("wrapped", "j", "wrapped text", r#"{"text":"wrapped text","generated":"","attachmentUris":[]}"#, operator),
                ("unv", "j", "quiet", "{}", r#"{"kind":"unverified"}"#),
            ] {
                conn.execute("INSERT INTO messages (id,channel_type,channel_id,sender_name,content,created_at,
                        operator_job_id,operator_source_payload,operator_author_provenance)
                    VALUES (?1,'thread','thread','Human',?2,1,?3,?4,?5)",
                    params![id, content, job, payload, provenance]).await?;
            }
            conn.execute("INSERT INTO messages (id,channel_type,channel_id,sender_name,content,created_at)
                VALUES ('unmarked','thread','thread','Human','opening',1)", ()).await?;
            for (id, run, event_type, content, parent) in [
                ("launch", "r", "user", "opening", None),
                ("launch-sub", "r", "user", "opening", Some("tool")),
                ("launch-sys", "r", "system:message", "opening", None),
                ("again", "r2", "user", "opening", None),
                ("bundle2", "r2", "system:message", "bundle", None),
                ("bundle3", "r2", "system:message", "bundle", None),
                ("pushed-launch", "r2", "user", "pushed text", None),
                ("wrapped-ev", "r2", "user", "[Interrupt wake pierced mute] wrapped text", None),
                ("unv-ev", "r2", "user", "quiet", None),
            ] {
                conn.execute("INSERT INTO events (id,run_id,sequence,timestamp,event_type,data,created_at,parent_tool_use_id)
                    VALUES (?1,?2,9,1,?3,?4,1,?5)",
                    params![id, run, event_type, serde_json::json!({"content": content}).to_string(), parent]).await?;
            }
            for (message, event) in [
                ("open", "launch-sub"), ("open", "launch-sys"), ("unmarked", "launch"),
                ("foreign", "launch"), ("missing", "launch"), ("wrapped", "wrapped-ev"),
            ] {
                record_thread_event_conn(conn, message, event).await?;
                assert!(by_id_conn(conn, message).await?.is_none(), "{message} on {event}");
            }
            record_thread_event_conn(conn, "open", "launch").await?;
            let opening = by_id_conn(conn, "open").await?.unwrap();
            assert_eq!((opening.event_id.as_str(), opening.run_id.as_str()), ("launch", "r"));
            assert_eq!((opening.item_ordinal, opening.current_revision), (0, 0));
            assert!(opening.source_queue_id.is_none());
            assert!(author_principal(&opening.author_provenance).is_some());

            // Launch then push: the first carrier keeps the delivery.
            conn.execute("INSERT INTO attention_pushes (id,recipient,content_ref,wake,boundary,key,created_at,delivered_event_id)
                VALUES ('dup-push','j','ref','passive','event','direct:c2:operator_message:open',1,'bundle2'),
                       ('first-push','j','ref','passive','event','direct:c3:operator_message:pushed',1,'bundle3')", ()).await?;
            record_push_event_conn(conn, "dup-push", "bundle2", 0).await?;
            assert_eq!(by_id_conn(conn, "open").await?.unwrap().event_id, "launch");
            // Push then launch: likewise.
            record_push_event_conn(conn, "first-push", "bundle3", 0).await?;
            record_thread_event_conn(conn, "pushed", "pushed-launch").await?;
            assert_eq!(by_id_conn(conn, "pushed").await?.unwrap().event_id, "bundle3");
            // A prompt proven unsent drops its revision-0 row, and redelivery records.
            conn.execute("DELETE FROM operator_deliveries WHERE id = 'pushed' AND current_revision = 0", ()).await?;
            record_thread_event_conn(conn, "pushed", "pushed-launch").await?;
            assert_eq!(by_id_conn(conn, "pushed").await?.unwrap().event_id, "pushed-launch");
            // A delivery a replacement took as its target is never carried again.
            conn.execute("INSERT INTO message_replacements (id,target_delivery_id) VALUES ('op','open')", ()).await?;
            assert!(record_thread_event_conn(conn, "open", "again").await.is_err());
            assert_eq!(by_id_conn(conn, "open").await?.unwrap().event_id, "launch");
            // A person nobody verified holds the latest-input position, never an edit.
            record_thread_event_conn(conn, "unv", "unv-ev").await?;
            let quiet = latest_conn(conn, "j").await?.unwrap();
            assert_eq!(quiet.id, "unv");
            assert!(author_principal(&quiet.author_provenance).is_none());
            assert!(serde_json::from_str::<OperatorSource>(&quiet.source_payload).is_err());
            Ok(())
        })).await.unwrap();
    }
}
