use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};

use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::operator_deliveries::OperatorDelivery;
use crate::turso::params;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryMode {
    Active,
    Audit,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReplacementStage {
    Reserved,
    Installed,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryReplacement {
    pub operation_id: String,
    pub revision: i64,
    pub cut_event_id: String,
    pub cut_item_ordinal: i64,
    pub abandoned_event_ids: Vec<String>,
    pub replacement_event_id: String,
    pub context_event_id: String,
    pub effects_notice: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalRejected {
    pub operation_id: Option<String>,
    pub reason: String,
}

impl JournalRejected {
    pub fn new(operation_id: Option<&str>, reason: impl Into<String>) -> Self {
        Self {
            operation_id: operation_id.map(str::to_string),
            reason: reason.into(),
        }
    }
}

impl std::fmt::Display for JournalRejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.operation_id {
            Some(operation_id) => write!(f, "{} (operation {operation_id})", self.reason),
            None => f.write_str(&self.reason),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct JournalPosition {
    pub run_seq: i64,
    pub sequence: i64,
}

impl JournalPosition {
    pub fn of_event(
        event: &crate::models::Event,
        run_sequences: &HashMap<String, i64>,
    ) -> Option<Self> {
        Some(Self {
            run_seq: *run_sequences.get(&event.run_id)?,
            sequence: i64::from(event.sequence),
        })
    }
}

pub fn suffix_ids(
    events: &[crate::models::Event],
    run_sequences: &HashMap<String, i64>,
    installed: &[HistoryReplacement],
    operation_id: &str,
    context: JournalPosition,
) -> Result<Vec<String>, JournalRejected> {
    let mut suffix = Vec::new();
    for event in events {
        if is_derived_row_id(&event.id, installed) {
            continue;
        }
        let position = JournalPosition::of_event(event, run_sequences).ok_or_else(|| {
            JournalRejected::new(
                Some(operation_id),
                format!("no stored position for {}", event.id),
            )
        })?;
        if position >= context {
            suffix.push((position, event.id.clone()));
        }
    }
    suffix.sort_unstable();
    Ok(suffix.into_iter().map(|(_, id)| id).collect())
}

#[derive(Debug, Default)]
pub struct SuffixPlacement {
    explicit: HashSet<String>,
    abandoned_from: HashMap<i64, i64>,
}

impl SuffixPlacement {
    pub fn hides(&self, id: &str, position: JournalPosition) -> bool {
        self.explicit.contains(id)
            || self
                .abandoned_from
                .get(&position.run_seq)
                .is_some_and(|from| position.sequence >= *from)
    }

    fn extend(&mut self, other: Self) {
        self.explicit.extend(other.explicit);
        for (run, from) in other.abandoned_from {
            self.abandoned_from
                .entry(run)
                .and_modify(|current| *current = (*current).min(from))
                .or_insert(from);
        }
    }
}

pub fn place_suffix(
    change: &HistoryReplacement,
    position: impl Fn(&str) -> Option<JournalPosition>,
) -> Result<SuffixPlacement, JournalRejected> {
    let reject = |reason| JournalRejected::new(Some(&change.operation_id), reason);
    let place = |id: &str| {
        position(id).ok_or_else(|| {
            reject(format!(
                "replacement history has no stored position for {id}"
            ))
        })
    };
    let cut = place(&change.cut_event_id)?;
    let context = place(&change.context_event_id)?;
    if context > cut {
        return Err(reject(
            "replacement context boundary is after its cut".into(),
        ));
    }
    let mut placement = SuffixPlacement::default();
    for id in &change.abandoned_event_ids {
        if id == &change.replacement_event_id {
            return Err(reject(format!(
                "replacement suffix names its own correction {id}"
            )));
        }
        if !placement.explicit.insert(id.clone()) {
            return Err(reject(format!("replacement suffix repeats {id}")));
        }
        let at = place(id)?;
        if at < context {
            return Err(reject(format!(
                "replacement suffix names {id}, which sits before its context boundary"
            )));
        }
        let from = match at.run_seq.cmp(&cut.run_seq) {
            std::cmp::Ordering::Less => continue,
            std::cmp::Ordering::Equal => cut.sequence,
            std::cmp::Ordering::Greater => i64::MIN,
        };
        placement.abandoned_from.insert(at.run_seq, from);
    }
    for boundary in [&change.cut_event_id, &change.context_event_id] {
        if !placement.explicit.contains(boundary) {
            return Err(reject(format!(
                "replacement suffix omits boundary {boundary}"
            )));
        }
    }
    Ok(placement)
}

const INSTALLED_HISTORY: &str = "SELECT id, installed_revision, cut_event_id, cut_item_ordinal,
        abandoned_event_ids, replacement_event_id,
        COALESCE(context_cut_event_id, cut_event_id), effects_notice
    FROM message_replacements WHERE job_id = ?1 AND stage = 'installed'
    ORDER BY installed_revision";

fn history_replacement_from_row(row: &crate::turso::Row) -> DbResult<HistoryReplacement> {
    let suffix: String = row.text(4)?;
    Ok(HistoryReplacement {
        operation_id: row.text(0)?,
        revision: row.get(1)?,
        cut_event_id: row.text(2)?,
        cut_item_ordinal: row.get(3)?,
        abandoned_event_ids: serde_json::from_str(&suffix)
            .map_err(|error| DbError::Row(error.to_string()))?,
        replacement_event_id: row.text(5)?,
        context_event_id: row.text(6)?,
        effects_notice: row.opt_text(7)?.filter(|notice| !notice.trim().is_empty()),
    })
}

pub async fn installed_history(db: &LocalDb, job_id: &str) -> DbResult<Vec<HistoryReplacement>> {
    db.query_all(
        INSTALLED_HISTORY,
        (job_id.to_string(),),
        history_replacement_from_row,
    )
    .await
}

pub async fn installed_history_conn(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<Vec<HistoryReplacement>> {
    let mut rows = conn.query(INSTALLED_HISTORY, params![job_id]).await?;
    let mut history = Vec::new();
    while let Some(row) = rows.next().await? {
        history.push(history_replacement_from_row(&row)?);
    }
    Ok(history)
}

pub async fn installed_revision(db: &LocalDb, job_id: &str) -> DbResult<i64> {
    Ok(db
        .query_opt(
            "SELECT COALESCE(MAX(installed_revision), 0) FROM message_replacements
             WHERE job_id = ?1 AND stage = 'installed'",
            (job_id.to_string(),),
            |row| row.i64(0),
        )
        .await?
        .unwrap_or(0))
}

pub fn project_events(
    rows: Vec<crate::models::Event>,
    replacements: &[HistoryReplacement],
    mode: HistoryMode,
    run_sequences: &HashMap<String, i64>,
) -> DbResult<Vec<crate::models::Event>> {
    if mode == HistoryMode::Audit || replacements.is_empty() {
        return Ok(rows);
    }
    let mut source = HashMap::new();
    for event in &rows {
        if event.id.is_empty() || source.insert(event.id.as_str(), event).is_some() {
            return Err(DbError::Row(
                "replacement history has ambiguous event identities".into(),
            ));
        }
        if JournalPosition::of_event(event, run_sequences).is_none() {
            return Err(DbError::Row(format!("no stored position for {}", event.id)));
        }
    }
    let position = |id: &str| JournalPosition::of_event(source.get(id)?, run_sequences);
    let (layout, suffix) = positioned_layout(replacements, position)
        .map_err(|error| DbError::Row(error.to_string()))?;
    let corrections: HashMap<_, _> = replacements
        .iter()
        .map(|change| {
            (
                change.operation_id.as_str(),
                change.replacement_event_id.as_str(),
            )
        })
        .collect();
    let mut slots = HashMap::new();
    for slot in layout.slots {
        let mut prefix =
            retained_carrier_items(source[slot.slot_event_id.as_str()], slot.retained_items)?;
        for (operation, notice) in &slot.effects_notices {
            let corrected = source[corrections[operation.as_str()]];
            prefix.push(effects_notice_event(corrected, operation, notice));
        }
        if let Some(id) = &slot.corrected_event_id {
            prefix.push(source[id.as_str()].clone());
        }
        slots.insert(slot.slot_event_id, prefix);
    }
    let mut active = Vec::with_capacity(rows.len());
    for row in rows {
        if let Some(prefix) = slots.remove(&row.id) {
            active.extend(prefix);
        }
        let at =
            JournalPosition::of_event(&row, run_sequences).expect("run coordinates checked above");
        if !layout.relocated.contains(&row.id) && !suffix.hides(&row.id, at) {
            active.push(row);
        }
    }
    Ok(active)
}

pub fn effects_notice_id(operation_id: &str) -> String {
    format!("{operation_id}:effects")
}

pub fn is_derived_row_id(id: &str, replacements: &[HistoryReplacement]) -> bool {
    replacements.iter().any(|change| {
        id == effects_notice_id(&change.operation_id)
            || id
                .strip_prefix(change.cut_event_id.as_str())
                .and_then(|rest| rest.strip_prefix(":item:"))
                .is_some_and(|ordinal| ordinal.parse::<usize>().is_ok())
    })
}

pub fn effects_notice_event(
    corrected: &crate::models::Event,
    operation_id: &str,
    notice: &str,
) -> crate::models::Event {
    let mut row = corrected.clone();
    row.id = effects_notice_id(operation_id);
    row.event_type = "system:message".into();
    row.parent_tool_use_id = None;
    row.data = serde_json::json!({
        "eventType": "system:message",
        "sessionId": corrected.session_id,
        "parentToolUseId": null,
        "content": notice,
        "isError": false,
        "raw": {
            "sender_name": "system",
            "generated": "replacement_effects",
            "operation_id": operation_id,
            "source_event_id": corrected.id,
        }
    })
    .to_string();
    row
}

pub fn run_after_installed_replacements_sql(run: &str, job: &str) -> String {
    format!(
        "NOT EXISTS (
            SELECT 1 FROM message_replacements mr
              LEFT JOIN runs nr ON nr.id = mr.new_run_id
             WHERE mr.job_id = {job} AND mr.stage = 'installed'
               AND (nr.id IS NULL
                    OR {run}.created_at < nr.created_at
                    OR ({run}.created_at = nr.created_at AND {run}.rowid < nr.rowid)))"
    )
}

pub fn retained_carrier_items(
    carrier: &crate::models::Event,
    cut_item_ordinal: i64,
) -> DbResult<Vec<crate::models::Event>> {
    if cut_item_ordinal == 0 {
        return Ok(Vec::new());
    }
    let data: serde_json::Value = serde_json::from_str(&carrier.data)
        .map_err(|_| DbError::Row("replacement carrier is not reconstructed".into()))?;
    let items = data
        .pointer("/raw/delivery_items")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| DbError::Row("replacement carrier lacks individual source items".into()))?;
    let ids = data
        .pointer("/raw/attention_push_ids")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| DbError::Row("replacement carrier lacks source coordinates".into()))?;
    let cut = usize::try_from(cut_item_ordinal)
        .map_err(|_| DbError::Row("invalid replacement item boundary".into()))?;
    if items.len() != ids.len() || cut >= items.len() {
        return Err(DbError::Row(
            "replacement carrier item coordinates are ambiguous".into(),
        ));
    }
    items[..cut]
        .iter()
        .enumerate()
        .map(|(ordinal, item)| {
            let event_type = item
                .get("event_type")
                .and_then(serde_json::Value::as_str)
                .filter(|kind| matches!(*kind, "user" | "system:message"))
                .ok_or_else(|| {
                    DbError::Row("replacement source item has no trusted type".into())
                })?;
            let content = item
                .get("content")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| {
                    DbError::Row("replacement source item has no complete content".into())
                })?;
            let mut retained = carrier.clone();
            retained.id = derived_item_id(&carrier.id, ordinal);
            retained.event_type = event_type.into();
            retained.data = serde_json::json!({
                "eventType": event_type,
                "sessionId": carrier.session_id,
                "parentToolUseId": null,
                "content": content,
                "isError": false,
                "raw": {"source_event_id": carrier.id, "source_item_ordinal": ordinal}
            })
            .to_string();
            Ok(retained)
        })
        .collect()
}

pub fn derived_item_id(carrier_id: &str, ordinal: usize) -> String {
    format!("{carrier_id}:item:{ordinal}")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogicalSlot {
    pub slot_event_id: String,
    pub retained_items: i64,
    pub corrected_event_id: Option<String>,
    pub effects_notices: Vec<(String, String)>,
}

#[derive(Debug, Default)]
pub struct ActiveLayout {
    pub revision: i64,
    pub relocated: HashSet<String>,
    pub slots: Vec<LogicalSlot>,
}

pub fn positioned_layout(
    replacements: &[HistoryReplacement],
    position: impl Fn(&str) -> Option<JournalPosition>,
) -> Result<(ActiveLayout, SuffixPlacement), JournalRejected> {
    let mut suffix = SuffixPlacement::default();
    let mut layout = ActiveLayout::default();
    let stored = |id: &str| {
        if is_derived_row_id(id, replacements) {
            None
        } else {
            position(id)
        }
    };
    for change in replacements {
        let reject = |reason| JournalRejected::new(Some(&change.operation_id), reason);
        if change.revision != layout.revision + 1 || change.cut_item_ordinal < 0 {
            return Err(reject(
                "replacement history has an unsupported or missing boundary".into(),
            ));
        }
        let placed = place_suffix(change, stored)?;
        for id in &placed.explicit {
            if stored(id).is_some_and(|at| suffix.hides(id, at)) {
                return Err(reject(format!(
                    "replacement suffix names {id}, which is already abandoned"
                )));
            }
        }
        let correction = &change.replacement_event_id;
        let at = stored(correction)
            .ok_or_else(|| reject(format!("no stored position for correction {correction}")))?;
        if suffix.hides(correction, at) || !layout.relocated.insert(correction.clone()) {
            return Err(reject(format!(
                "correction {correction} is not a new active event"
            )));
        }
        layout.revision = change.revision;
        let slot = match layout.slots.iter().position(|slot| {
            slot.corrected_event_id.as_deref() == Some(change.cut_event_id.as_str())
        }) {
            Some(chained) if change.cut_item_ordinal == 0 => chained,
            Some(_) => return Err(reject("a correction has no individual items to cut".into())),
            None => {
                layout.slots.push(LogicalSlot {
                    slot_event_id: change.cut_event_id.clone(),
                    retained_items: change.cut_item_ordinal,
                    corrected_event_id: None,
                    effects_notices: Vec::new(),
                });
                layout.slots.len() - 1
            }
        };
        for other in &mut layout.slots {
            if other
                .corrected_event_id
                .as_deref()
                .is_some_and(|id| placed.explicit.contains(id))
            {
                other.corrected_event_id = None;
            }
        }
        layout.slots[slot].corrected_event_id = Some(change.replacement_event_id.clone());
        if let Some(notice) = &change.effects_notice {
            layout.slots[slot]
                .effects_notices
                .push((change.operation_id.clone(), notice.clone()));
        }
        suffix.extend(placed);
    }
    let surviving: HashSet<_> = layout
        .slots
        .iter()
        .filter_map(|slot| slot.corrected_event_id.as_deref())
        .collect();
    for change in replacements {
        let id = &change.replacement_event_id;
        if surviving.contains(id.as_str()) && stored(id).is_some_and(|at| suffix.hides(id, at)) {
            return Err(JournalRejected::new(
                Some(&change.operation_id),
                format!("correction {id} shares a run with an abandoned suffix"),
            ));
        }
    }
    Ok((layout, suffix))
}

pub async fn invalidate_for_send_conn(conn: &TrackedConnection, job_id: &str) -> DbResult<()> {
    conn.execute(
        "INSERT INTO job_history_revisions(job_id, send_generation) VALUES (?1, 1)
         ON CONFLICT(job_id) DO UPDATE SET send_generation = send_generation + 1",
        (job_id,),
    )
    .await?;
    conn.execute(
        "UPDATE message_replacements SET stage = 'failed', failure_code = 'send_conflict'
         WHERE job_id = ?1 AND stage = 'reserved'",
        (job_id,),
    )
    .await?;
    Ok(())
}

pub async fn mark_provider_unsafe_conn(
    conn: &TrackedConnection,
    operation_id: &str,
) -> DbResult<()> {
    let changed = conn
        .execute(
            "UPDATE message_replacements SET provider_continuation_unsafe = 1
         WHERE id = ?1 AND stage = 'reserved'",
            (operation_id,),
        )
        .await?;
    if changed != 1 {
        return Err(DbError::Row(
            "replacement reservation is no longer current".into(),
        ));
    }
    conn.execute(
        "UPDATE job_history_revisions SET provider_continuation_unsafe = 1
         WHERE job_id = (SELECT job_id FROM message_replacements WHERE id = ?1)",
        (operation_id,),
    )
    .await?;
    Ok(())
}

pub async fn fail_reserved_conn(
    conn: &TrackedConnection,
    operation_id: &str,
    failure_code: &str,
) -> DbResult<()> {
    conn.execute(
        "UPDATE message_replacements SET stage = 'failed', failure_code = ?2
         WHERE id = ?1 AND stage = 'reserved'",
        params![operation_id, failure_code],
    )
    .await?;
    Ok(())
}

pub async fn invalidate_native_starts_on_start(db: &LocalDb, boot_at: i64) -> DbResult<u64> {
    db.write(|conn| {
        Box::pin(async move {
            // WHY: boot timestamps have second precision and can repeat, so this
            // keys on an unspent token rather than comparing clocks.
            conn.execute(
                "UPDATE message_replacements SET native_start_token = ?1
                 WHERE stage = 'installed' AND native_start_token IS NULL",
                params![format!("restart:{boot_at}")],
            )
            .await
            .map_err(Into::into)
        })
    })
    .await
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JobHistoryState {
    pub revision: i64,
    pub send_generation: i64,
    pub provider_continuation_unsafe: bool,
}

pub async fn history_state_conn(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<JobHistoryState> {
    let mut rows = conn
        .query(
            "SELECT revision, send_generation, provider_continuation_unsafe
             FROM job_history_revisions WHERE job_id = ?1",
            params![job_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(JobHistoryState::default());
    };
    Ok(JobHistoryState {
        revision: row.i64(0)?,
        send_generation: row.i64(1)?,
        provider_continuation_unsafe: row.i64(2)? != 0,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplacementConflict {
    MissingSource,
    NotLatest,
    StaleRevision,
    StaleHistory,
    LaterOperatorInput,
    SendConflict,
    AnotherReservation,
    IdempotencyMismatch,
    HeadMoved,
    NoLongerReserved,
    NotOwner,
    UnsupportedBackend,
}

impl ReplacementConflict {
    pub fn code(self) -> &'static str {
        match self {
            Self::MissingSource => "missing_source",
            Self::NotLatest => "not_latest",
            Self::StaleRevision => "stale_revision",
            Self::StaleHistory => "stale_history",
            Self::LaterOperatorInput => "later_operator_input",
            Self::SendConflict => "send_conflict",
            Self::AnotherReservation => "another_reservation",
            Self::IdempotencyMismatch => "idempotency_mismatch",
            Self::HeadMoved => "head_moved",
            Self::NoLongerReserved => "no_longer_reserved",
            Self::NotOwner => "not_owner",
            Self::UnsupportedBackend => "unsupported_backend",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplacementOperation {
    pub id: String,
    pub job_id: String,
    pub idempotency_key: String,
    pub request_payload: String,
    pub expected_history_revision: i64,
    pub send_generation: i64,
    pub target_delivery_id: String,
    pub target_revision: i64,
    pub captured_turn_id: String,
    pub captured_run_id: Option<String>,
    pub old_session_id: String,
    pub replacement_payload: String,
    pub cut_event_id: String,
    pub cut_item_ordinal: i64,
    pub abandoned_event_ids: Vec<String>,
    pub effects_notice: Option<String>,
    pub continuation: Option<String>,
    pub provider_continuation_unsafe: bool,
    pub stage: ReplacementStage,
    pub failure_code: Option<String>,
    pub new_session_id: Option<String>,
    pub new_turn_id: Option<String>,
    pub replacement_event_id: Option<String>,
    pub installed_revision: Option<i64>,
    pub created_at: i64,
    pub new_run_id: Option<String>,
    pub context_cut_event_id: Option<String>,
    pub context_cut_item_ordinal: Option<i64>,
}

const OPERATION_COLUMNS: &str = "id, job_id, idempotency_key, request_payload,
 expected_history_revision, send_generation, target_delivery_id, target_revision,
 captured_turn_id, captured_run_id, old_session_id, replacement_payload, cut_event_id,
 cut_item_ordinal, abandoned_event_ids, effects_notice, continuation,
 provider_continuation_unsafe, stage, failure_code, new_session_id, new_turn_id,
 replacement_event_id, installed_revision, created_at, new_run_id, context_cut_event_id,
 context_cut_item_ordinal";

fn operation_from_row(row: &crate::turso::Row) -> DbResult<ReplacementOperation> {
    let stage = match row.text(18)?.as_str() {
        "reserved" => ReplacementStage::Reserved,
        "installed" => ReplacementStage::Installed,
        "failed" => ReplacementStage::Failed,
        other => return Err(DbError::Row(format!("unknown replacement stage {other}"))),
    };
    Ok(ReplacementOperation {
        id: row.text(0)?,
        job_id: row.text(1)?,
        idempotency_key: row.text(2)?,
        request_payload: row.text(3)?,
        expected_history_revision: row.i64(4)?,
        send_generation: row.i64(5)?,
        target_delivery_id: row.text(6)?,
        target_revision: row.i64(7)?,
        captured_turn_id: row.text(8)?,
        captured_run_id: row.opt_text(9)?,
        old_session_id: row.text(10)?,
        replacement_payload: row.text(11)?,
        cut_event_id: row.text(12)?,
        cut_item_ordinal: row.i64(13)?,
        abandoned_event_ids: serde_json::from_str(&row.text(14)?)
            .map_err(|error| DbError::Row(error.to_string()))?,
        effects_notice: row.opt_text(15)?,
        continuation: row.opt_text(16)?,
        provider_continuation_unsafe: row.i64(17)? != 0,
        stage,
        failure_code: row.opt_text(19)?,
        new_session_id: row.opt_text(20)?,
        new_turn_id: row.opt_text(21)?,
        replacement_event_id: row.opt_text(22)?,
        installed_revision: row.opt_i64(23)?,
        created_at: row.i64(24)?,
        new_run_id: row.opt_text(25)?,
        context_cut_event_id: row.opt_text(26)?,
        context_cut_item_ordinal: row.opt_i64(27)?,
    })
}

pub async fn record_context_cut_conn(
    conn: &TrackedConnection,
    operation_id: &str,
    event_id: &str,
    item_ordinal: i64,
) -> DbResult<bool> {
    let changed = conn
        .execute(
            "UPDATE message_replacements
             SET context_cut_event_id = ?2, context_cut_item_ordinal = ?3
             WHERE id = ?1 AND stage = 'reserved'",
            params![operation_id, event_id, item_ordinal],
        )
        .await?;
    Ok(changed == 1)
}

async fn operation_where_conn(
    conn: &TrackedConnection,
    predicate: &str,
    a: &str,
    b: Option<&str>,
) -> DbResult<Option<ReplacementOperation>> {
    let mut rows = conn
        .query(
            &format!("SELECT {OPERATION_COLUMNS} FROM message_replacements WHERE {predicate}"),
            params![a, b],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| operation_from_row(&row))
        .transpose()
}

pub async fn operation_conn(
    conn: &TrackedConnection,
    operation_id: &str,
) -> DbResult<Option<ReplacementOperation>> {
    operation_where_conn(conn, "id = ?1 AND ?2 IS NULL", operation_id, None).await
}

pub async fn operation(db: &LocalDb, operation_id: &str) -> DbResult<Option<ReplacementOperation>> {
    let operation_id = operation_id.to_string();
    db.read(move |conn| {
        let operation_id = operation_id.clone();
        Box::pin(async move { operation_conn(conn, &operation_id).await })
    })
    .await
}

pub async fn installed_for_turn_conn(
    conn: &TrackedConnection,
    turn_id: &str,
) -> DbResult<Option<ReplacementOperation>> {
    operation_where_conn(
        conn,
        "new_turn_id = ?1 AND stage = 'installed' AND ?2 IS NULL
         AND EXISTS (SELECT 1 FROM turns t WHERE t.id = new_turn_id AND t.state = 'pending')",
        turn_id,
        None,
    )
    .await
}

pub const REPLACEMENT_BOUNDARY_REASON: &str = "message_replacement";

pub const CORRECTION_RECOVERY_START_REASON: &str = "correction_recovery";

pub const CORRECTION_CHAIN_LIMIT: usize = 64;

#[derive(Debug, Clone)]
pub struct RecoveredCorrection {
    pub operation: ReplacementOperation,
    pub later: Vec<OperatorDelivery>,
}

struct ChainTurn {
    job_id: Option<String>,
    session_id: String,
    run_id: Option<String>,
    predecessor_id: Option<String>,
    state: String,
    end_reason: String,
    start_reason: String,
}

async fn chain_turn_conn(conn: &TrackedConnection, turn_id: &str) -> DbResult<Option<ChainTurn>> {
    let mut rows = conn
        .query(
            "SELECT job_id, session_id, run_id, predecessor_id, state, COALESCE(end_reason, ''),
                    start_reason
             FROM turns WHERE id = ?1",
            params![turn_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    Ok(Some(ChainTurn {
        job_id: row.opt_text(0)?,
        session_id: row.text(1)?,
        run_id: row.opt_text(2)?,
        predecessor_id: row.opt_text(3)?,
        state: row.text(4)?,
        end_reason: row.text(5)?,
        start_reason: row.text(6)?,
    }))
}

async fn exists_conn(conn: &TrackedConnection, sql: &str, arg: &str) -> DbResult<bool> {
    let mut rows = conn.query(sql, params![arg]).await?;
    Ok(rows.next().await?.is_some())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ModelAnswer {
    Answered,
    NotAnswered,
    Unknown,
}

fn archived_row_answers(codec: Option<&str>, blob: Option<&[u8]>) -> Option<bool> {
    let bytes = super::events::decompress(codec?, blob?).ok()?;
    let body: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    Some(
        body.pointer("/raw/is_api_error_message")
            .and_then(serde_json::Value::as_bool)
            != Some(true),
    )
}

async fn model_answer_conn(conn: &TrackedConnection, run_id: &str) -> DbResult<ModelAnswer> {
    if exists_conn(
        conn,
        "SELECT 1 FROM events WHERE run_id = ?1 AND event_type = 'assistant'
           AND parent_tool_use_id IS NULL AND COALESCE(storage_mode, 'full') = 'full'
           AND COALESCE(json_extract(data, '$.raw.is_api_error_message'), 0) = 0 LIMIT 1",
        run_id,
    )
    .await?
    {
        return Ok(ModelAnswer::Answered);
    }
    let mut unreadable = 0;
    let mut rows = conn
        .query(
            "SELECT codec, data_blob FROM events WHERE run_id = ?1 AND event_type = 'assistant'
               AND parent_tool_use_id IS NULL AND COALESCE(storage_mode, 'full') <> 'full'",
            params![run_id],
        )
        .await?;
    while let Some(row) = rows.next().await? {
        let codec = row.opt_text(0)?;
        let blob = match row.get_value(1)? {
            crate::turso::Value::Blob(bytes) => Some(bytes),
            _ => None,
        };
        match archived_row_answers(codec.as_deref(), blob.as_deref()) {
            Some(true) => return Ok(ModelAnswer::Answered),
            Some(false) => {}
            None => unreadable += 1,
        }
    }
    drop(rows);
    if unreadable > 0 {
        log::warn!(
            "whether the model answered run {run_id} is unknown: {unreadable} archived rows cannot be read"
        );
        return Ok(ModelAnswer::Unknown);
    }
    if super::events::history::run_evicted_conn(conn, run_id).await? {
        log::warn!(
            "whether the model answered run {run_id} is unknown: its history is archived in a pack"
        );
        return Ok(ModelAnswer::Unknown);
    }
    Ok(ModelAnswer::NotAnswered)
}

async fn unanswered_interruption_conn(
    conn: &TrackedConnection,
    turn: &ChainTurn,
) -> DbResult<bool> {
    match turn.run_id.as_deref() {
        Some(run) => {
            let interrupted = matches!(
                turn.end_reason.as_str(),
                "host_restart" | "orphaned_pending"
            );
            Ok(interrupted && model_answer_conn(conn, run).await? == ModelAnswer::NotAnswered)
        }
        None => Ok(matches!(
            turn.end_reason.as_str(),
            "host_restart" | "orphaned_pending" | "launch_refused"
        )),
    }
}

async fn correction_chain_conn(
    conn: &TrackedConnection,
    job_id: &str,
    from: &str,
    mut chain: HashSet<String>,
) -> DbResult<Option<(ReplacementOperation, HashSet<String>)>> {
    let mut current = from.to_string();
    for _ in 0..CORRECTION_CHAIN_LIMIT {
        if !chain.insert(current.clone()) {
            return Err(DbError::Row(format!("turn predecessor cycle at {current}")));
        }
        let Some(turn) = chain_turn_conn(conn, &current).await? else {
            return Ok(None);
        };
        if turn.job_id.as_deref() != Some(job_id)
            || turn.state == "pending"
            || !unanswered_interruption_conn(conn, &turn).await?
        {
            return Ok(None);
        }
        if let Some(operation) = operation_where_conn(
            conn,
            "new_turn_id = ?1 AND stage = 'installed' AND ?2 IS NULL",
            &current,
            None,
        )
        .await?
        {
            return Ok(Some((operation, chain)));
        }
        if turn.run_id.is_some() && turn.start_reason != CORRECTION_RECOVERY_START_REASON {
            return Ok(None);
        }
        let Some(predecessor) = turn.predecessor_id else {
            return Ok(None);
        };
        current = predecessor;
    }
    Err(DbError::Row(format!(
        "the correction chain of job {job_id} exceeds {CORRECTION_CHAIN_LIMIT} interrupted launches"
    )))
}

#[derive(Debug, Clone)]
pub enum CorrectionBinding {
    Current(Box<RecoveredCorrection>),
    Blocked,
    Stale,
}

async fn correction_binding_conn(
    conn: &TrackedConnection,
    job_id: &str,
    session_id: &str,
    from: &str,
    carrying: HashSet<String>,
) -> DbResult<Option<CorrectionBinding>> {
    let Some((operation, chain)) = correction_chain_conn(conn, job_id, from, carrying).await?
    else {
        return Ok(None);
    };
    let history = history_state_conn(conn, job_id).await?;
    if operation.installed_revision != Some(history.revision) {
        return Ok(Some(CorrectionBinding::Stale));
    }
    if reserved_for_job_conn(conn, job_id).await?.is_some() {
        return Ok(Some(CorrectionBinding::Blocked));
    }
    let mut rows = conn
        .query(
            "SELECT 1 FROM jobs WHERE id = ?1 AND current_session_id = ?2",
            params![job_id, session_id],
        )
        .await?;
    if rows.next().await?.is_none() {
        return Ok(Some(CorrectionBinding::Stale));
    }
    drop(rows);
    let Some(event_id) = operation.replacement_event_id.as_deref() else {
        return Ok(Some(CorrectionBinding::Stale));
    };
    let mut rows = conn
        .query(
            "SELECT delivery_order FROM operator_deliveries WHERE job_id = ?1 AND event_id = ?2",
            params![job_id, event_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(Some(CorrectionBinding::Stale));
    };
    let order = row.i64(0)?;
    drop(rows);
    let later = crate::operator_deliveries::after_conn(conn, job_id, order).await?;
    let outside_chain = later.iter().any(|delivery| {
        !delivery
            .turn_id
            .as_ref()
            .is_some_and(|turn| chain.contains(turn))
    });
    if outside_chain {
        return Ok(Some(CorrectionBinding::Stale));
    }
    Ok(Some(CorrectionBinding::Current(Box::new(
        RecoveredCorrection { operation, later },
    ))))
}

pub async fn correction_for_restart_conn(
    conn: &TrackedConnection,
    job_id: &str,
    restart_turn_id: &str,
) -> DbResult<Option<CorrectionBinding>> {
    let Some(turn) = chain_turn_conn(conn, restart_turn_id).await? else {
        return Ok(None);
    };
    correction_binding_conn(
        conn,
        job_id,
        &turn.session_id,
        restart_turn_id,
        HashSet::new(),
    )
    .await
}

pub async fn correction_for_pending_turn_conn(
    conn: &TrackedConnection,
    turn_id: &str,
) -> DbResult<Option<CorrectionBinding>> {
    let Some(turn) = chain_turn_conn(conn, turn_id).await? else {
        return Ok(None);
    };
    if turn.state != "pending" || turn.start_reason != CORRECTION_RECOVERY_START_REASON {
        return Ok(None);
    }
    let (Some(job_id), Some(predecessor)) =
        (turn.job_id.as_deref(), turn.predecessor_id.as_deref())
    else {
        return Ok(Some(CorrectionBinding::Stale));
    };
    Ok(Some(
        correction_binding_conn(
            conn,
            job_id,
            &turn.session_id,
            predecessor,
            HashSet::from([turn_id.to_string()]),
        )
        .await?
        .unwrap_or(CorrectionBinding::Stale),
    ))
}

const MESSAGE_REPLACEMENT_ROTATION: &str = "rotated_message_replacement";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnprovenReplacementContext {
    pub session_id: String,
    pub revision: i64,
}

pub async fn unproven_replacement_context_conn(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<Option<UnprovenReplacementContext>> {
    let history = history_state_conn(conn, job_id).await?;
    if history.revision == 0 {
        return Ok(None);
    }
    let revision = history.revision.to_string();
    let Some(operation) = operation_where_conn(
        conn,
        "job_id = ?1 AND stage = 'installed' AND installed_revision = CAST(?2 AS INTEGER)",
        job_id,
        Some(revision.as_str()),
    )
    .await?
    else {
        return Ok(None);
    };
    let Some(installed_session) = operation.new_session_id else {
        return Ok(None);
    };
    let mut rows = conn
        .query(
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            params![job_id],
        )
        .await?;
    let current = match rows.next().await? {
        Some(row) => row.opt_text(0)?,
        None => None,
    };
    drop(rows);
    let Some(current) = current else {
        return Ok(None);
    };
    let mut session = installed_session;
    let mut visited = HashSet::new();
    for _ in 0..CORRECTION_CHAIN_LIMIT {
        if !visited.insert(session.clone()) {
            return Err(DbError::Row(format!(
                "session rotation cycle at {session} in job {job_id}'s replacement lineage"
            )));
        }
        if session == current {
            let mut runs = conn
                .query(
                    "SELECT id FROM runs WHERE session_id = ?1",
                    params![current.as_str()],
                )
                .await?;
            let mut ids = Vec::new();
            while let Some(row) = runs.next().await? {
                ids.push(row.text(0)?);
            }
            drop(runs);
            for run in ids {
                if model_answer_conn(conn, &run).await? == ModelAnswer::Answered {
                    return Ok(None);
                }
            }
            return Ok(Some(UnprovenReplacementContext {
                session_id: current,
                revision: history.revision,
            }));
        }
        let mut rows = conn
            .query(
                "SELECT s.replaced_by_id, s.terminal_reason, n.job_id
                   FROM sessions s LEFT JOIN sessions n ON n.id = s.replaced_by_id
                  WHERE s.id = ?1 AND s.job_id = ?2",
                params![session.as_str(), job_id],
            )
            .await?;
        let row = rows.next().await?;
        let Some(row) = row else {
            return Err(DbError::Row(format!(
                "session {session} of job {job_id}'s replacement lineage is not the job's"
            )));
        };
        let (next, reason, next_job) = (row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?);
        drop(rows);
        let Some(next) = next else {
            return Err(DbError::Row(format!(
                "job {job_id}'s replacement lineage ends at {session} without reaching its current session"
            )));
        };
        if next_job.as_deref() != Some(job_id) {
            return Err(DbError::Row(format!(
                "session {session} of job {job_id} was rotated onto {next}, which is not the job's"
            )));
        }
        match reason.as_deref() {
            Some(MESSAGE_REPLACEMENT_ROTATION) => session = next,
            Some(_) => return Ok(None),
            None => {
                return Err(DbError::Row(format!(
                    "session {session} of job {job_id}'s replacement lineage was rotated without a recorded reason"
                )))
            }
        }
    }
    Err(DbError::Row(format!(
        "job {job_id}'s replacement lineage exceeds {CORRECTION_CHAIN_LIMIT} session rotations"
    )))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CorrectionOwnership {
    NotCorrection,
    Current,
    Blocked,
    Stale,
}

pub async fn correction_ownership_conn(
    conn: &TrackedConnection,
    turn_id: &str,
) -> DbResult<CorrectionOwnership> {
    let Some(turn) = chain_turn_conn(conn, turn_id).await? else {
        return Ok(CorrectionOwnership::NotCorrection);
    };
    let installed = operation_where_conn(
        conn,
        "new_turn_id = ?1 AND stage = 'installed' AND ?2 IS NULL",
        turn_id,
        None,
    )
    .await?;
    if installed.is_none() && turn.start_reason != CORRECTION_RECOVERY_START_REASON {
        return Ok(CorrectionOwnership::NotCorrection);
    }
    if turn.state != "pending" {
        return Ok(CorrectionOwnership::Stale);
    }
    let Some(job_id) = turn.job_id.as_deref() else {
        return Ok(CorrectionOwnership::Stale);
    };
    let mut rows = conn
        .query(
            "SELECT 1 FROM jobs WHERE id = ?1 AND current_turn_id = ?2 AND current_session_id = ?3",
            params![job_id, turn_id, turn.session_id.as_str()],
        )
        .await?;
    let at_head = rows.next().await?.is_some();
    drop(rows);
    if !at_head {
        return Ok(CorrectionOwnership::Stale);
    }
    if let Some(operation) = installed {
        let history = history_state_conn(conn, job_id).await?;
        return Ok(if operation.installed_revision != Some(history.revision) {
            CorrectionOwnership::Stale
        } else if reserved_for_job_conn(conn, job_id).await?.is_some() {
            CorrectionOwnership::Blocked
        } else {
            CorrectionOwnership::Current
        });
    }
    Ok(
        match correction_for_pending_turn_conn(conn, turn_id).await? {
            Some(CorrectionBinding::Current(_)) => CorrectionOwnership::Current,
            Some(CorrectionBinding::Blocked) => CorrectionOwnership::Blocked,
            Some(CorrectionBinding::Stale) | None => CorrectionOwnership::Stale,
        },
    )
}

pub async fn pending_for_job_conn(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<Option<ReplacementOperation>> {
    operation_where_conn(
        conn,
        "id = (SELECT newest.id FROM message_replacements newest WHERE newest.job_id = ?1
               ORDER BY newest.created_at DESC, newest.rowid DESC LIMIT 1)
         AND (stage = 'reserved' OR (stage = 'failed' AND draft_dismissed_at IS NULL))
         AND ?2 IS NULL",
        job_id,
        None,
    )
    .await
}

pub async fn dismiss_draft_conn(
    conn: &TrackedConnection,
    job_id: &str,
    operation_id: &str,
    now: i64,
) -> DbResult<bool> {
    let changed = conn
        .execute(
            "UPDATE message_replacements SET draft_dismissed_at = ?3
             WHERE id = ?1 AND job_id = ?2 AND stage = 'failed' AND draft_dismissed_at IS NULL",
            params![operation_id, job_id, now],
        )
        .await?;
    Ok(changed == 1)
}

pub async fn claim_native_start_conn(
    conn: &TrackedConnection,
    operation_id: &str,
    token: &str,
) -> DbResult<bool> {
    Ok(conn
        .execute(
            "UPDATE message_replacements SET native_start_token = ?2
             WHERE id = ?1 AND stage = 'installed' AND native_start_token IS NULL",
            params![operation_id, token],
        )
        .await?
        == 1)
}

pub async fn spend_native_start_for_withdrawn_run_conn(
    conn: &TrackedConnection,
    run_id: &str,
) -> DbResult<bool> {
    Ok(conn
        .execute(
            "UPDATE message_replacements SET native_start_token = 'withdrawn:' || ?1
             WHERE new_run_id = ?1 AND stage = 'installed' AND native_start_token IS NULL",
            params![run_id],
        )
        .await?
        == 1)
}

pub async fn installed_for_run_conn(
    conn: &TrackedConnection,
    run_id: &str,
) -> DbResult<Option<ReplacementOperation>> {
    operation_where_conn(
        conn,
        "new_run_id = ?1 AND stage = 'installed' AND ?2 IS NULL",
        run_id,
        None,
    )
    .await
}

pub async fn later_operator_input_conn(conn: &TrackedConnection, job_id: &str) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT EXISTS (
                 SELECT 1 FROM queued_messages
                 WHERE job_id = ?1 AND kind = 'operator' AND delivered_at IS NULL
             )",
            params![job_id],
        )
        .await?;
    if let Some(row) = rows.next().await? {
        if row.i64(0)? != 0 {
            return Ok(true);
        }
    }
    drop(rows);
    let mut rows = conn
        .query(
            "SELECT key FROM attention_pushes
             WHERE recipient = ?1 AND delivered_event_id IS NULL AND retired_at IS NULL",
            params![job_id],
        )
        .await?;
    let mut carried = Vec::new();
    while let Some(row) = rows.next().await? {
        if let Some(id) = crate::push_keys::input_message_id_from_key(&row.text(0)?) {
            carried.push(id.to_string());
        }
    }
    drop(rows);
    for message_id in carried {
        let mut rows = conn
            .query(
                "SELECT 1 FROM messages m
                 WHERE m.id = ?1 AND m.operator_job_id = ?2
                   AND m.operator_source_payload IS NOT NULL
                   AND NOT EXISTS (SELECT 1 FROM operator_deliveries d WHERE d.id = m.id)",
                params![message_id.as_str(), job_id],
            )
            .await?;
        if rows.next().await?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn validate_target_conn(
    conn: &TrackedConnection,
    job_id: &str,
    delivery_id: &str,
    expected_revision: i64,
    expected_history_revision: i64,
) -> DbResult<Result<(OperatorDelivery, JobHistoryState), ReplacementConflict>> {
    let Some(latest) = crate::operator_deliveries::latest_conn(conn, job_id).await? else {
        return Ok(Err(ReplacementConflict::MissingSource));
    };
    if latest.id != delivery_id {
        return Ok(Err(ReplacementConflict::NotLatest));
    }
    if latest.current_revision != expected_revision {
        return Ok(Err(ReplacementConflict::StaleRevision));
    }
    let state = history_state_conn(conn, job_id).await?;
    if state.revision != expected_history_revision {
        return Ok(Err(ReplacementConflict::StaleHistory));
    }
    if later_operator_input_conn(conn, job_id).await? {
        return Ok(Err(ReplacementConflict::LaterOperatorInput));
    }
    Ok(Ok((latest, state)))
}

pub struct EditableTarget {
    pub delivery: OperatorDelivery,
    pub history: JobHistoryState,
}

pub async fn editable_target_conn(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<Option<EditableTarget>> {
    let Some(latest) = crate::operator_deliveries::latest_conn(conn, job_id).await? else {
        return Ok(None);
    };
    if reserved_for_job_conn(conn, job_id).await?.is_some() {
        return Ok(None);
    }
    let state = history_state_conn(conn, job_id).await?;
    Ok(validate_target_conn(
        conn,
        job_id,
        &latest.id,
        latest.current_revision,
        state.revision,
    )
    .await?
    .ok()
    .map(|(delivery, history)| EditableTarget { delivery, history }))
}

async fn reserved_for_job_conn(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<Option<ReplacementOperation>> {
    operation_where_conn(
        conn,
        "job_id = ?1 AND stage = 'reserved' AND ?2 IS NULL",
        job_id,
        None,
    )
    .await
}

#[derive(Debug, Clone)]
pub struct ReserveRequest {
    pub operation_id: String,
    pub job_id: String,
    pub idempotency_key: String,
    pub request_payload: String,
    pub expected_history_revision: i64,
    pub target_delivery_id: String,
    pub target_revision: i64,
    pub captured_turn_id: String,
    pub captured_run_id: Option<String>,
    pub old_session_id: String,
    pub replacement_payload: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReserveOutcome {
    Reserved(ReplacementOperation),
    Existing(ReplacementOperation),
    Conflict(ReplacementConflict),
}

pub async fn reserve_conn(
    conn: &TrackedConnection,
    request: &ReserveRequest,
) -> DbResult<ReserveOutcome> {
    if let Some(prior) = operation_where_conn(
        conn,
        "job_id = ?1 AND idempotency_key = ?2",
        &request.job_id,
        Some(&request.idempotency_key),
    )
    .await?
    {
        return Ok(
            if crate::remote_lifecycle::same_request_payload(
                &prior.request_payload,
                &request.request_payload,
            ) {
                ReserveOutcome::Existing(prior)
            } else {
                ReserveOutcome::Conflict(ReplacementConflict::IdempotencyMismatch)
            },
        );
    }
    if reserved_for_job_conn(conn, &request.job_id)
        .await?
        .is_some()
    {
        return Ok(ReserveOutcome::Conflict(
            ReplacementConflict::AnotherReservation,
        ));
    }
    let (target, state) = match validate_target_conn(
        conn,
        &request.job_id,
        &request.target_delivery_id,
        request.target_revision,
        request.expected_history_revision,
    )
    .await?
    {
        Ok(valid) => valid,
        Err(conflict) => return Ok(ReserveOutcome::Conflict(conflict)),
    };
    conn.execute(
        "INSERT INTO job_history_revisions(job_id) VALUES (?1) ON CONFLICT(job_id) DO NOTHING",
        params![request.job_id.as_str()],
    )
    .await?;
    conn.execute(
        "INSERT INTO message_replacements
         (id, job_id, idempotency_key, request_payload, expected_history_revision,
          send_generation, target_delivery_id, target_revision, captured_turn_id,
          captured_run_id, old_session_id, replacement_payload, cut_event_id,
          cut_item_ordinal, stage, created_at)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,'reserved',?15)",
        params![
            request.operation_id.as_str(),
            request.job_id.as_str(),
            request.idempotency_key.as_str(),
            request.request_payload.as_str(),
            request.expected_history_revision,
            state.send_generation,
            target.id.as_str(),
            target.current_revision,
            request.captured_turn_id.as_str(),
            request.captured_run_id.as_deref(),
            request.old_session_id.as_str(),
            request.replacement_payload.as_str(),
            target.event_id.as_str(),
            target.item_ordinal,
            request.created_at
        ],
    )
    .await?;
    let reserved = operation_conn(conn, &request.operation_id)
        .await?
        .ok_or_else(|| DbError::Row("reserved replacement vanished".into()))?;
    Ok(ReserveOutcome::Reserved(reserved))
}

pub async fn record_preparation_conn(
    conn: &TrackedConnection,
    operation_id: &str,
    abandoned_event_ids: &[String],
    effects_notice: Option<&str>,
    continuation: &str,
) -> DbResult<bool> {
    let suffix = serde_json::to_string(abandoned_event_ids)
        .map_err(|error| DbError::Row(error.to_string()))?;
    let changed = conn
        .execute(
            "UPDATE message_replacements
             SET abandoned_event_ids = ?2, effects_notice = ?3, continuation = ?4
             WHERE id = ?1 AND stage = 'reserved'",
            params![operation_id, suffix.as_str(), effects_notice, continuation],
        )
        .await?;
    Ok(changed == 1)
}

#[derive(Debug, Clone)]
pub struct InstallRecord {
    pub operation_id: String,
    pub new_session_id: String,
    pub new_turn_id: String,
    pub new_run_id: String,
    pub replacement_event_id: String,
}

pub async fn install_conn(
    conn: &TrackedConnection,
    record: &InstallRecord,
) -> DbResult<Result<ReplacementOperation, ReplacementConflict>> {
    let (operation, state) = match validate_install_conn(conn, &record.operation_id).await? {
        Ok(valid) => valid,
        Err(conflict) => return Ok(Err(conflict)),
    };
    let installed_revision = state.revision + 1;
    conn.execute(
        "UPDATE job_history_revisions SET revision = ?2, provider_continuation_unsafe = 0
         WHERE job_id = ?1 AND revision = ?3",
        params![
            operation.job_id.as_str(),
            installed_revision,
            state.revision
        ],
    )
    .await?;
    let changed = conn
        .execute(
            "UPDATE message_replacements
             SET stage = 'installed', new_session_id = ?2, new_turn_id = ?3,
                 replacement_event_id = ?4, installed_revision = ?5, new_run_id = ?6
             WHERE id = ?1 AND stage = 'reserved'",
            params![
                record.operation_id.as_str(),
                record.new_session_id.as_str(),
                record.new_turn_id.as_str(),
                record.replacement_event_id.as_str(),
                installed_revision,
                record.new_run_id.as_str()
            ],
        )
        .await?;
    if changed != 1 {
        return Err(DbError::Row("replacement installation raced".into()));
    }
    let mut rows = conn
        .query(
            "SELECT COALESCE(context_cut_event_id, cut_event_id) FROM message_replacements WHERE id = ?1",
            params![record.operation_id.as_str()],
        )
        .await?;
    let cut = match rows.next().await? {
        Some(row) => row.text(0)?,
        None => return Err(DbError::Row("installed replacement vanished".into())),
    };
    drop(rows);
    super::session_rollovers::retire_rolled_back_conn(conn, &operation.job_id, &cut).await?;
    operation_conn(conn, &record.operation_id)
        .await?
        .map(Ok)
        .ok_or_else(|| DbError::Row("installed replacement vanished".into()))
}

pub async fn validate_install_conn(
    conn: &TrackedConnection,
    operation_id: &str,
) -> DbResult<Result<(ReplacementOperation, JobHistoryState), ReplacementConflict>> {
    let Some(operation) = operation_conn(conn, operation_id).await? else {
        return Err(DbError::Row("replacement operation is absent".into()));
    };
    if operation.stage != ReplacementStage::Reserved {
        return Ok(Err(match operation.failure_code.as_deref() {
            Some("send_conflict") => ReplacementConflict::SendConflict,
            _ => ReplacementConflict::NoLongerReserved,
        }));
    }
    if operation.continuation.is_none()
        || !operation
            .abandoned_event_ids
            .iter()
            .any(|id| id == &operation.cut_event_id)
    {
        return Err(DbError::Row(
            "replacement was installed before its preparation was recorded".into(),
        ));
    }
    let state = match validate_target_conn(
        conn,
        &operation.job_id,
        &operation.target_delivery_id,
        operation.target_revision,
        operation.expected_history_revision,
    )
    .await?
    {
        Ok((_, state)) => state,
        Err(conflict) => return Ok(Err(conflict)),
    };
    if state.send_generation != operation.send_generation {
        return Ok(Err(ReplacementConflict::SendConflict));
    }
    Ok(Ok((operation, state)))
}

pub async fn installed_launch_run_ids_conn(conn: &TrackedConnection) -> DbResult<Vec<String>> {
    let mut rows = conn
        .query(
            "SELECT m.new_run_id FROM message_replacements m
             JOIN turns t ON t.id = m.new_turn_id
             WHERE m.stage = 'installed' AND m.new_run_id IS NOT NULL
               AND t.state = 'pending'",
            (),
        )
        .await?;
    let mut runs = Vec::new();
    while let Some(row) = rows.next().await? {
        runs.push(row.text(0)?);
    }
    Ok(runs)
}

pub async fn clear_provider_unsafe_conn(conn: &TrackedConnection, job_id: &str) -> DbResult<()> {
    conn.execute(
        "UPDATE job_history_revisions SET provider_continuation_unsafe = 0 WHERE job_id = ?1",
        params![job_id],
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn edit(revision: i64, cut: &str, suffix: &[&str], corrected: &str) -> HistoryReplacement {
        HistoryReplacement {
            operation_id: format!("op-{revision}"),
            revision,
            cut_event_id: cut.into(),
            cut_item_ordinal: 0,
            abandoned_event_ids: suffix.iter().map(|id| (*id).into()).collect(),
            replacement_event_id: corrected.into(),
            context_event_id: cut.into(),
            effects_notice: None,
        }
    }

    fn event(id: &str, kind: &str, content: &str) -> crate::models::Event {
        serde_json::from_value(serde_json::json!({
            "id": id, "runId": format!("run-{}", &id[..1]),
            "sequence": if id.ends_with("-answer") { 2 } else { 1 }, "timestamp": 1,
            "eventType": kind, "data": serde_json::json!({"content": content}).to_string(),
            "createdAt": 1,
        }))
        .unwrap()
    }

    fn exchange_rows(ids: &[&str]) -> Vec<crate::models::Event> {
        ids.iter().map(|id| event(id, "user", id)).collect()
    }

    fn ids(rows: &[crate::models::Event]) -> Vec<&str> {
        rows.iter().map(|event| event.id.as_str()).collect()
    }

    fn exchange_position(rows: &[crate::models::Event], id: &str) -> Option<JournalPosition> {
        JournalPosition::of_event(rows.iter().find(|row| row.id == id)?, &exchange_sequences())
    }

    fn exchange_sequences() -> HashMap<String, i64> {
        ('A'..='E')
            .enumerate()
            .map(|(index, run)| (format!("run-{run}"), index as i64 + 1))
            .collect()
    }

    #[test]
    fn a_late_timestamp_does_not_put_a_retained_boundary_in_the_suffix() {
        let mut seed = event("A-seed", "user", "seed");
        seed.sequence = 1;
        seed.timestamp = 1000;
        seed.created_at = seed.timestamp;
        let mut message = event("A-message", "user", "original");
        message.sequence = 2;
        message.timestamp = 1001;
        message.created_at = message.timestamp;
        let mut boundary = event("A-boundary", "system:session_boundary", "boundary");
        boundary.sequence = 0;
        boundary.timestamp = 1004;
        boundary.created_at = boundary.timestamp;
        let corrected = event("B-correction", "user", "correction");
        let runs = exchange_sequences();
        let mut rows = vec![seed, message, boundary];
        let mut change = edit(1, "A-message", &[], "B-correction");
        let context = JournalPosition {
            run_seq: 1,
            sequence: 2,
        };
        change.abandoned_event_ids =
            suffix_ids(&rows, &runs, &[], &change.operation_id, context).unwrap();
        assert_eq!(change.abandoned_event_ids, ["A-message"]);
        let position =
            |id: &str| JournalPosition::of_event(rows.iter().find(|row| row.id == id)?, &runs);
        assert!(place_suffix(&change, position).is_ok());
        let mut bad = change.clone();
        bad.abandoned_event_ids.push("A-boundary".into());
        let rejected = place_suffix(&bad, position).unwrap_err();
        assert_eq!(rejected.operation_id.as_deref(), Some("op-1"));
        assert!(rejected.reason.contains("before its context boundary"));

        rows.push(corrected);
        let active = project_events(
            rows.clone(),
            std::slice::from_ref(&change),
            HistoryMode::Active,
            &runs,
        )
        .unwrap();
        assert_eq!(ids(&active), ["A-seed", "B-correction", "A-boundary"]);
        assert_eq!(
            ids(&project_events(rows.clone(), &[change], HistoryMode::Audit, &runs).unwrap()),
            ids(&rows)
        );
    }

    #[test]
    fn late_rows_follow_touched_run_numbers_not_display_order() {
        let mut rows = exchange_rows(&[
            "D-late",
            "D-named",
            "A-keep",
            "A-context",
            "B-cut",
            "B-prefix",
            "B-late",
            "C-untouched",
            "E-correction",
        ]);
        rows[4].sequence = 2;
        rows[6].sequence = 3;
        let runs = exchange_sequences();
        let mut change = edit(
            1,
            "B-cut",
            &["A-context", "B-cut", "D-named"],
            "E-correction",
        );
        change.context_event_id = "A-context".into();
        let active = project_events(
            rows.clone(),
            std::slice::from_ref(&change),
            HistoryMode::Active,
            &runs,
        )
        .unwrap();
        assert_eq!(
            ids(&active),
            ["A-keep", "E-correction", "B-prefix", "C-untouched"]
        );

        rows[8].run_id = "run-D".into();
        rows[8].sequence = 4;
        let error = project_events(rows, &[change], HistoryMode::Active, &runs).unwrap_err();
        assert!(error
            .to_string()
            .contains("shares a run with an abandoned suffix"));
    }

    #[test]
    fn effects_notices_precede_their_correction_and_survive_a_repeat_edit() {
        let rows = vec![
            event("A", "user", "a"),
            event("B", "user", "typo"),
            event("B-answer", "assistant", "abandoned"),
            event("C", "user", "first fix"),
            event("C-answer", "assistant", "also abandoned"),
            event("D", "user", "second fix"),
        ];
        let mut first = edit(1, "B", &["B", "B-answer"], "C");
        first.effects_notice = Some("NOTICE_ONE".into());
        let mut second = edit(2, "C", &["C", "C-answer"], "D");
        second.effects_notice = Some("NOTICE_TWO".into());
        let changes = [first, second];
        let active =
            project_events(rows, &changes, HistoryMode::Active, &exchange_sequences()).unwrap();
        let ids: Vec<&str> = active.iter().map(|event| event.id.as_str()).collect();
        assert_eq!(ids, vec!["A", "op-1:effects", "op-2:effects", "D"]);
        assert_eq!(active[1].event_type, "system:message");
        let notice: serde_json::Value = serde_json::from_str(&active[1].data).unwrap();
        assert_eq!(notice["raw"]["sender_name"], "system");
        assert_eq!(notice["raw"]["generated"], "replacement_effects");
        assert!(active[1].data.contains("NOTICE_ONE"));
        assert!(active[2].data.contains("NOTICE_TWO"));

        let rows = vec![
            event("A", "user", "a"),
            event("A-answer", "assistant", "spans the third delivery"),
            event("B", "user", "typo"),
            event("B-answer", "assistant", "abandoned"),
            event("C", "user", "first fix"),
            event("C-answer", "assistant", "also abandoned"),
            event("D", "user", "second fix"),
            event("D-answer", "assistant", "abandoned by the third"),
            event("E", "user", "third fix"),
        ];
        let runs = exchange_sequences();
        let active_before =
            project_events(rows.clone(), &changes, HistoryMode::Active, &runs).unwrap();
        let before: Vec<&str> = active_before
            .iter()
            .map(|event| event.id.as_str())
            .collect();
        assert_eq!(
            before,
            vec![
                "A",
                "A-answer",
                "op-1:effects",
                "op-2:effects",
                "D",
                "D-answer",
                "E"
            ]
        );
        let span = suffix_ids(
            &active_before[..active_before.len() - 1],
            &runs,
            &changes,
            "op-3",
            JournalPosition {
                run_seq: 1,
                sequence: 2,
            },
        )
        .unwrap();
        assert_eq!(span, vec!["A-answer", "D", "D-answer"]);
        let mut third = edit(3, "D", &[], "E");
        third.abandoned_event_ids = span;
        third.context_event_id = "A-answer".into();
        let mut chained = changes.to_vec();
        chained.push(third);
        let ids: Vec<String> = project_events(rows.clone(), &chained, HistoryMode::Active, &runs)
            .unwrap()
            .into_iter()
            .map(|event| event.id)
            .collect();
        assert_eq!(ids, vec!["A", "op-1:effects", "op-2:effects", "E"]);
        let mut corrupt = chained.clone();
        corrupt[2].abandoned_event_ids.push("op-1:effects".into());
        assert!(project_events(rows, &corrupt, HistoryMode::Active, &runs).is_err());

        let rows = exchange_rows(&["A", "B", "B-answer", "C", "C-answer", "D"]);
        let (layout, _) = positioned_layout(&changes, |id| exchange_position(&rows, id)).unwrap();
        assert_eq!(
            layout.slots[0].effects_notices,
            vec![
                ("op-1".to_string(), "NOTICE_ONE".to_string()),
                ("op-2".to_string(), "NOTICE_TWO".to_string())
            ]
        );
    }

    #[test]
    fn a_spanning_assistant_is_abandoned_while_the_correction_keeps_the_cut_slot() {
        let mut rows = exchange_rows(&[
            "A",
            "A-answer",
            "A-spanning",
            "A-result",
            "B",
            "B-answer",
            "C",
        ]);
        rows[2].sequence = 3;
        rows[3].sequence = 4;
        let runs = exchange_sequences();
        let mut change = edit(1, "B", &["A-spanning", "B", "B-answer"], "C");
        change.context_event_id = "A-spanning".into();
        let active = project_events(
            rows.clone(),
            std::slice::from_ref(&change),
            HistoryMode::Active,
            &runs,
        )
        .unwrap();
        assert_eq!(ids(&active), ["A", "A-answer", "A-result", "C"]);
        assert_eq!(
            ids(&project_events(
                rows.clone(),
                std::slice::from_ref(&change),
                HistoryMode::Audit,
                &runs
            )
            .unwrap()),
            ids(&rows)
        );
        let mut early = change.clone();
        early.abandoned_event_ids.push("A-answer".into());
        assert!(project_events(rows.clone(), &[early], HistoryMode::Active, &runs).is_err());
        change.abandoned_event_ids.retain(|id| id != "A-spanning");
        assert!(project_events(rows, &[change], HistoryMode::Active, &runs).is_err());
    }

    #[test]
    fn repeated_edits_compose_at_original_position_without_resurrection() {
        let rows = exchange_rows(&[
            "A", "A-answer", "B", "B-answer", "C", "C-answer", "D", "D-answer",
        ]);
        let edits = [
            edit(1, "B", &["B", "B-answer"], "C"),
            edit(2, "C", &["C", "C-answer"], "D"),
        ];
        let runs = exchange_sequences();
        let active = project_events(rows.clone(), &edits, HistoryMode::Active, &runs).unwrap();
        assert_eq!(ids(&active), ["A", "A-answer", "D", "D-answer"]);
        assert_eq!(
            ids(&project_events(rows.clone(), &edits, HistoryMode::Audit, &runs).unwrap()),
            ids(&rows)
        );
    }

    #[test]
    fn layout_keeps_a_chained_correction_in_the_first_slot() {
        let mut second = edit(2, "C", &["C", "C-answer"], "D");
        second.cut_item_ordinal = 0;
        let mut first = edit(1, "B", &["B", "B-answer"], "C");
        first.cut_item_ordinal = 2;
        let rows = exchange_rows(&["A", "B", "B-answer", "C", "C-answer", "D"]);
        let (layout, suffix) =
            positioned_layout(&[first, second], |id| exchange_position(&rows, id)).unwrap();
        assert_eq!(layout.revision, 2);
        assert_eq!(
            layout.slots,
            vec![LogicalSlot {
                slot_event_id: "B".into(),
                retained_items: 2,
                corrected_event_id: Some("D".into()),
                effects_notices: Vec::new(),
            }]
        );
        for hidden in ["B", "B-answer", "C", "C-answer"] {
            assert!(
                suffix.hides(hidden, exchange_position(&rows, hidden).unwrap()),
                "{hidden}"
            );
        }
        assert!(!suffix.hides("D", exchange_position(&rows, "D").unwrap()));
        assert!(layout.relocated.contains("D"));
    }

    #[test]
    fn layout_fails_closed_on_a_gap_or_a_cut_that_is_no_longer_active() {
        let rows = exchange_rows(&["A", "B", "B-answer", "C", "D"]);
        let position = |id: &str| exchange_position(&rows, id);
        assert!(positioned_layout(&[edit(2, "B", &["B"], "C")], position).is_err());
        assert!(positioned_layout(
            &[
                edit(1, "B", &["B", "B-answer"], "C"),
                edit(2, "B-answer", &["B-answer"], "D"),
            ],
            position
        )
        .is_err());
        assert!(positioned_layout(&[edit(1, "B", &["A"], "C")], position).is_err());
    }

    #[test]
    fn partial_carrier_and_late_old_run_events_never_restore_abandoned_content() {
        fn event(
            id: &str,
            run: &str,
            sequence: i32,
            data: serde_json::Value,
        ) -> crate::models::Event {
            serde_json::from_value(serde_json::json!({
                "id":id, "runId":run, "sessionId":run, "sequence":sequence,
                "timestamp":1, "eventType":"user", "data":data.to_string(),
                "createdAt":1, "turnId":run
            }))
            .unwrap()
        }
        let mut rows = vec![
            event("A", "old", 1, serde_json::json!({"content":"safe earlier"})),
            event(
                "bundle",
                "old",
                2,
                serde_json::json!({
                    "content":"ABANDONED_JOINED_CANARY",
                    "raw":{
                        "attention_push_ids":["safe-push","target-push"],
                        "delivery_items":[
                            {"event_type":"user","content":"safe individual"},
                            {"event_type":"user","content":"ABANDONED_ITEM_CANARY"}
                        ]
                    }
                }),
            ),
            event(
                "answer",
                "old",
                3,
                serde_json::json!({"content":"ABANDONED_ANSWER_CANARY"}),
            ),
            event(
                "late",
                "old",
                4,
                serde_json::json!({"content":"ABANDONED_LATE_CANARY"}),
            ),
            event(
                "corrected",
                "new",
                1,
                serde_json::json!({"content":"corrected"}),
            ),
            event(
                "new-answer",
                "new",
                2,
                serde_json::json!({"content":"new answer"}),
            ),
        ];
        let mut change = edit(1, "bundle", &["bundle", "answer"], "corrected");
        change.cut_item_ordinal = 1;
        change.effects_notice = Some("prior effects".into());
        let runs = HashMap::from([
            ("old".to_string(), 1),
            ("new".to_string(), 2),
            ("next".to_string(), 3),
        ]);
        let active = project_events(
            rows.clone(),
            std::slice::from_ref(&change),
            HistoryMode::Active,
            &runs,
        )
        .unwrap();
        assert_eq!(
            suffix_ids(
                &active,
                &runs,
                std::slice::from_ref(&change),
                "next",
                JournalPosition {
                    run_seq: 1,
                    sequence: 2
                }
            )
            .unwrap(),
            ["corrected", "new-answer"]
        );
        assert_eq!(
            active
                .iter()
                .map(|event| event.id.as_str())
                .collect::<Vec<_>>(),
            vec![
                "A",
                "bundle:item:0",
                "op-1:effects",
                "corrected",
                "new-answer"
            ]
        );
        assert!(active[1].data.contains("safe individual"));
        assert!(!active.iter().any(|event| event.data.contains("ABANDONED_")));
        let mut next = edit(2, "A", &[], "latest");
        next.abandoned_event_ids = suffix_ids(
            &active,
            &runs,
            std::slice::from_ref(&change),
            &next.operation_id,
            JournalPosition {
                run_seq: 1,
                sequence: 1,
            },
        )
        .unwrap();
        assert_eq!(next.abandoned_event_ids, ["A", "corrected", "new-answer"]);
        rows.push(event(
            "latest",
            "next",
            0,
            serde_json::json!({"content":"latest"}),
        ));
        let crossed =
            project_events(rows.clone(), &[change, next], HistoryMode::Active, &runs).unwrap();
        assert_eq!(ids(&crossed), ["latest", "bundle:item:0", "op-1:effects"]);
        let notice: serde_json::Value = serde_json::from_str(&crossed[2].data).unwrap();
        assert_eq!(notice["raw"]["source_event_id"], "corrected");
        assert!(project_events(rows, &[], HistoryMode::Audit, &runs)
            .unwrap()
            .iter()
            .any(|event| event.data.contains("ABANDONED_LATE_CANARY")));
    }

    #[test]
    fn missing_or_ambiguous_history_never_yields_a_partial_seed() {
        let edits = vec![edit(1, "B", &["B", "answer"], "C")];
        for rows in [
            vec!["A", "B", "C"],
            vec!["A", "B", "answer"],
            vec!["B", "B", "answer", "C"],
        ] {
            let mut rows = exchange_rows(&rows);
            for row in &mut rows {
                if row.id == "answer" {
                    row.run_id = "run-B".into();
                    row.sequence = 2;
                }
            }
            assert!(
                project_events(rows, &edits, HistoryMode::Active, &exchange_sequences()).is_err()
            );
        }
    }
}

#[cfg(test)]
mod journal_tests {
    use super::*;

    async fn seed(conn: &TrackedConnection) -> DbResult<()> {
        for sql in [
            "INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES ('p','default','P','p','/tmp/p',1,1)",
            "INSERT INTO jobs (id,project_id,node_name,uri_segment,status,created_at,updated_at)
             VALUES ('j','p','builder','builder','running',1,1)",
            "INSERT INTO runs (id,project_id,job_id,status,created_at,updated_at)
             VALUES ('r','p','j','live',1,1)",
            "INSERT INTO events (id,run_id,sequence,timestamp,event_type,data,created_at)
             VALUES ('e','r',1,1,'user','{}',1)",
            "INSERT INTO queued_messages (id,job_id,content,delivery,created_at,delivered_at,
                 operator_source_payload,operator_author_provenance)
             VALUES ('q','j','typo','queue',1,1,
                 '{\"text\":\"typo\",\"generated\":\"\",\"attachmentUris\":[]}','{\"kind\":\"operator\"}')",
        ] {
            conn.execute(sql, ()).await?;
        }
        crate::operator_deliveries::record_queued_event_conn(conn, "q", "e").await
    }

    async fn exec_all(conn: &TrackedConnection, statements: &[&str]) -> DbResult<()> {
        for statement in statements {
            conn.execute(statement, ()).await?;
        }
        Ok(())
    }

    fn request(key: &str, payload: &str) -> ReserveRequest {
        ReserveRequest {
            operation_id: format!("op-{key}"),
            job_id: "j".into(),
            idempotency_key: key.into(),
            request_payload: payload.into(),
            expected_history_revision: 0,
            target_delivery_id: "q".into(),
            target_revision: 0,
            captured_turn_id: "t".into(),
            captured_run_id: Some("r".into()),
            old_session_id: "s".into(),
            replacement_payload: "{\"text\":\"fixed\"}".into(),
            created_at: 5,
        }
    }

    #[tokio::test]
    async fn reservation_is_idempotent_and_a_send_fails_it_without_queueing_behind_it() {
        let db = crate::storage::migrated_test_db("replacement-journal.db").await;
        db.write(|conn| {
            Box::pin(async move {
                seed(conn).await?;
                let editable = editable_target_conn(conn, "j").await?.expect("editable");
                assert_eq!(
                    (editable.delivery.id.as_str(), editable.history.revision),
                    ("q", 0)
                );

                let ReserveOutcome::Reserved(first) =
                    reserve_conn(conn, &request("k1", "a")).await?
                else {
                    panic!("first edit reserves");
                };
                assert_eq!(
                    (first.cut_event_id.as_str(), first.cut_item_ordinal),
                    ("e", 0)
                );
                assert_eq!(
                    reserve_conn(conn, &request("k1", "a")).await?,
                    ReserveOutcome::Existing(first.clone())
                );
                assert_eq!(
                    reserve_conn(conn, &request("k1", "b")).await?,
                    ReserveOutcome::Conflict(ReplacementConflict::IdempotencyMismatch)
                );
                assert_eq!(
                    reserve_conn(conn, &request("k2", "a")).await?,
                    ReserveOutcome::Conflict(ReplacementConflict::AnotherReservation)
                );
                assert!(
                    editable_target_conn(conn, "j").await?.is_none(),
                    "a reservation hides Edit"
                );

                conn.execute(
                    "INSERT INTO queued_messages (id,job_id,content,delivery,created_at)
                     VALUES ('later','j','later','queue',6)",
                    (),
                )
                .await?;
                let failed = operation_conn(conn, &first.id).await?.unwrap();
                assert_eq!(failed.stage, ReplacementStage::Failed);
                assert_eq!(failed.failure_code.as_deref(), Some("send_conflict"));
                assert_eq!(
                    failed.replacement_payload, "{\"text\":\"fixed\"}",
                    "the draft survives"
                );
                assert_eq!(
                    reserve_conn(conn, &request("k3", "a")).await?,
                    ReserveOutcome::Conflict(ReplacementConflict::LaterOperatorInput)
                );
                assert!(editable_target_conn(conn, "j").await?.is_none());

                assert_eq!(
                    pending_for_job_conn(conn, "j").await?.map(|op| op.id),
                    Some(first.id.clone())
                );
                assert!(dismiss_draft_conn(conn, "j", &first.id, 9).await?);
                assert!(!dismiss_draft_conn(conn, "j", &first.id, 10).await?);
                assert!(pending_for_job_conn(conn, "j").await?.is_none());
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_thread_send_queued_before_installation_refuses_it() {
        use crate::push_keys::{direct_push_key, DirectTrigger};
        let db = crate::storage::migrated_test_db("replacement-queued-send.db").await;
        db.write(|conn| {
            Box::pin(async move {
                seed(conn).await?;
                conn.execute(
                    "INSERT INTO messages (id, channel_type, channel_id, sender_name, content, created_at,
                         operator_job_id, operator_source_payload, operator_author_provenance)
                     VALUES ('b', 'thread', 'thread-1', 'external', 'and also', 6,
                         'j', '{}', '{\"kind\":\"unverified\"}')",
                    (),
                )
                .await?;
                assert!(!later_operator_input_conn(conn, "j").await?);
                let ReserveOutcome::Reserved(operation) =
                    reserve_conn(conn, &request("k", "a")).await?
                else {
                    panic!("an unqueued send does not stop a reservation");
                };
                assert!(
                    record_preparation_conn(conn, &operation.id, &["e".into()], None, "{}")
                        .await?
                );

                let key = direct_push_key("carrier", Some(DirectTrigger::Input("b")));
                conn.execute(
                    "INSERT INTO attention_pushes (id, recipient, content_ref, wake, boundary, key, created_at)
                     VALUES ('push-b', 'j', 'ref', 'wake', 'event', ?1, 7)",
                    params![key.as_str()],
                )
                .await?;
                assert!(later_operator_input_conn(conn, "j").await?);
                let record = InstallRecord {
                    operation_id: operation.id.clone(),
                    new_session_id: "s2".into(),
                    new_turn_id: "t2".into(),
                    new_run_id: "r2".into(),
                    replacement_event_id: "e2".into(),
                };
                assert_eq!(
                    install_conn(conn, &record).await?.unwrap_err(),
                    ReplacementConflict::LaterOperatorInput
                );
                let unchanged = operation_conn(conn, &operation.id).await?.unwrap();
                assert_eq!(unchanged.stage, ReplacementStage::Reserved);
                assert_eq!(unchanged.new_run_id, None);
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn installation_revalidates_writes_nothing_on_conflict_and_claims_its_run() {
        let db = crate::storage::migrated_test_db("replacement-install.db").await;
        db.write(|conn| {
            Box::pin(async move {
                seed(conn).await?;
                let ReserveOutcome::Reserved(operation) = reserve_conn(conn, &request("k", "a")).await? else {
                    panic!("reserves");
                };
                let record = InstallRecord {
                    operation_id: operation.id.clone(),
                    new_session_id: "s2".into(),
                    new_turn_id: "t2".into(),
                    new_run_id: "r2".into(),
                    replacement_event_id: "e2".into(),
                };
                assert!(install_conn(conn, &record).await.is_err());
                assert!(record_preparation_conn(conn, &operation.id, &["e".into()], None, "{}").await?);

                conn.execute("UPDATE job_history_revisions SET revision = 7 WHERE job_id = 'j'", ()).await?;
                assert_eq!(
                    install_conn(conn, &record).await?.unwrap_err(),
                    ReplacementConflict::StaleHistory
                );
                assert_eq!(operation_conn(conn, &operation.id).await?.unwrap().stage, ReplacementStage::Reserved);
                conn.execute("UPDATE job_history_revisions SET revision = 0, provider_continuation_unsafe = 1 WHERE job_id = 'j'", ()).await?;

                let installed = install_conn(conn, &record).await?.expect("installs");
                assert_eq!(installed.stage, ReplacementStage::Installed);
                assert_eq!(installed.installed_revision, Some(1));
                assert_eq!(installed.new_run_id.as_deref(), Some("r2"));
                let state = history_state_conn(conn, "j").await?;
                assert_eq!((state.revision, state.provider_continuation_unsafe), (1, false));
                assert!(install_conn(conn, &record).await?.is_err());
                assert!(conn
                    .execute("UPDATE message_replacements SET stage = 'failed', failure_code = 'x' WHERE id = ?1", params![operation.id.as_str()])
                    .await
                    .is_err());

                for assignment in [
                    "request_payload = '{}'",
                    "replacement_payload = '{}'",
                    "abandoned_event_ids = '[]'",
                    "continuation = '{\"changed\":true}'",
                    "new_run_id = 'another-run'",
                ] {
                    assert!(conn.execute(
                        &format!("UPDATE message_replacements SET {assignment} WHERE id = ?1"),
                        params![operation.id.as_str()],
                    ).await.is_err(), "{assignment} must remain immutable");
                }
                assert_eq!(operation_conn(conn, &operation.id).await?.unwrap(), installed);

                conn.execute(
                    "INSERT INTO turns (id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
                     VALUES ('t2','s2','j',1,'pending','follow_up',6,6)",
                    (),
                )
                .await?;
                assert_eq!(installed_launch_run_ids_conn(conn).await?, vec!["r2".to_string()]);
                conn.execute("UPDATE turns SET state = 'running' WHERE id = 't2'", ()).await?;
                assert!(installed_launch_run_ids_conn(conn).await?.is_empty());

                exec_all(conn, &[
                    "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
                       VALUES ('s2','j','claude','open',2,6,6)",
                    "UPDATE jobs SET current_session_id = 's2' WHERE id = 'j'",
                ])
                .await?;
                let unproven = |session: &str| {
                    Some(UnprovenReplacementContext {
                        session_id: session.into(),
                        revision: 1,
                    })
                };
                assert_eq!(unproven_replacement_context_conn(conn, "j").await?, unproven("s2"));
                exec_all(conn, &[
                    "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
                       VALUES ('s3','j','claude','closed',3,7,7)",
                    "UPDATE sessions SET status = 'closed', replaced_by_id = 's3',
                            terminal_reason = 'rotated_message_replacement' WHERE id = 's2'",
                    "UPDATE jobs SET current_session_id = 's3' WHERE id = 'j'",
                ])
                .await?;
                assert_eq!(unproven_replacement_context_conn(conn, "j").await?, unproven("s3"));
                exec_all(conn, &[
                    "INSERT INTO runs (id,project_id,job_id,session_id,status,created_at,updated_at)
                       VALUES ('r3','p','j','s3','live',7,7)",
                    "INSERT INTO events (id,run_id,sequence,timestamp,event_type,data,created_at)
                       VALUES ('a3','r3',1,7,'assistant','{\"content\":\"answered\"}',7)",
                ])
                .await?;
                assert_eq!(unproven_replacement_context_conn(conn, "j").await?, None, "answered");
                conn.execute("DELETE FROM events WHERE id = 'a3'", ()).await?;

                conn.execute("UPDATE sessions SET terminal_reason = 'rotated_compaction' WHERE id = 's2'", ()).await?;
                assert_eq!(unproven_replacement_context_conn(conn, "j").await?, None);
                conn.execute("UPDATE sessions SET terminal_reason = NULL WHERE id = 's2'", ()).await?;
                assert!(unproven_replacement_context_conn(conn, "j").await.is_err());
                exec_all(conn, &[
                    "UPDATE sessions SET terminal_reason = 'rotated_message_replacement' WHERE id = 's2'",
                    "UPDATE sessions SET replaced_by_id = 's2',
                            terminal_reason = 'rotated_message_replacement' WHERE id = 's3'",
                    "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
                       VALUES ('elsewhere','j','claude','closed',9,8,8)",
                    "UPDATE jobs SET current_session_id = 'elsewhere' WHERE id = 'j'",
                ])
                .await?;
                assert!(unproven_replacement_context_conn(conn, "j").await.is_err(), "cycle");
                let mut previous = "s3".to_string();
                for link in 0..CORRECTION_CHAIN_LIMIT {
                    let id = format!("chain-{link}");
                    conn.execute(
                        "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
                           VALUES (?1,'j','claude','closed',10,8,8)",
                        params![id.as_str()],
                    )
                    .await?;
                    conn.execute(
                        "UPDATE sessions SET replaced_by_id = ?1,
                                terminal_reason = 'rotated_message_replacement' WHERE id = ?2",
                        params![id.as_str(), previous.as_str()],
                    )
                    .await?;
                    previous = id;
                }
                conn.execute(
                    "UPDATE jobs SET current_session_id = ?1 WHERE id = 'j'",
                    params![previous.as_str()],
                )
                .await?;
                assert!(unproven_replacement_context_conn(conn, "j").await.is_err(), "past the bound");
                Ok(())
            })
        })
        .await
        .unwrap();
    }
}
