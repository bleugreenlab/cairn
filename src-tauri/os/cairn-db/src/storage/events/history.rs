use crate::sql::text_in_list;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use serde_json::Value as Json;
use turso::Value;

use super::columns::{event_from_row, event_from_row_at, EVENT_COLUMNS, EVENT_COLUMN_COUNT};
use super::reconstruct::{reconstruct_events_reporting, Reconstruction, RECONSTRUCT_BATCH_ROWS};
use crate::models::Event;
use crate::storage::history_pack::{decode_event_row, HistoryPack, PackError, ScopeKind, Section};
use crate::storage::quarantine::withhold_pack_rows_reporting;
use crate::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};

pub async fn load_session_lineage_ids(
    db: &LocalDb,
    session_id: &str,
) -> Result<Vec<String>, DbError> {
    let mut chain = vec![session_id.to_string()];
    let mut current = session_id.to_string();
    loop {
        let parent = db
            .query_opt(
                "SELECT parent.id
                 FROM sessions child
                 JOIN sessions parent ON parent.id = child.parent_session_id
                 WHERE child.id = ?1
                   AND parent.replaced_by_id = child.id
                   AND parent.job_id IS child.job_id",
                turso::params![current.as_str()],
                |row| row.opt_text(0),
            )
            .await?
            .flatten();
        match parent {
            Some(parent_id) if !chain.contains(&parent_id) => {
                current = parent_id.clone();
                chain.push(parent_id);
            }
            _ => break,
        }
    }
    chain.reverse();
    Ok(chain)
}

pub fn lineage_run_positions_sql(placeholders: &str) -> String {
    format!("SELECT id FROM runs WHERE session_id IN ({placeholders}) ORDER BY created_at ASC, rowid ASC")
}

pub async fn lineage_run_positions(
    db: &LocalDb,
    lineage: &[String],
) -> Result<std::collections::HashMap<String, usize>, DbError> {
    let (placeholders, run_params) = text_in_list(lineage);
    let ordered_run_ids: Vec<String> = db
        .query_all(
            lineage_run_positions_sql(&placeholders),
            run_params,
            |row| row.text(0),
        )
        .await?;
    Ok(ordered_run_ids
        .into_iter()
        .enumerate()
        .map(|(i, id)| (id, i))
        .collect())
}

pub async fn load_lineage_events_after_count(
    db: &LocalDb,
    lineage: &[String],
    offset: i64,
) -> Result<Vec<Event>, DbError> {
    let skip = usize::try_from(offset.max(0)).unwrap_or(usize::MAX);
    let lineage = lineage.to_vec();
    let mut reader = HistoryReader::new(db);
    if let Some(page) = reader
        .hot_sessions_after_count(&lineage, offset.max(0))
        .await?
    {
        return Ok(page.into_events());
    }
    let run_position = lineage_run_positions(db, &lineage).await?;
    reader
        .prime_sessions_and_runs(&lineage, &run_position.keys().cloned().collect::<Vec<_>>())
        .await?;
    let mut keys = Vec::new();
    for sid in &lineage {
        keys.extend(reader.session_event_keys(sid).await?);
    }
    keys.sort_by_key(|key| {
        (
            run_position.get(&key.run_id).copied().unwrap_or(usize::MAX),
            key.sequence,
        )
    });
    let selected: Vec<_> = keys.into_iter().skip(skip).collect();
    let order: std::collections::HashMap<String, usize> = selected
        .iter()
        .enumerate()
        .map(|(index, key)| (key.id.clone(), index))
        .collect();
    let mut by_run = std::collections::HashMap::<String, Vec<String>>::new();
    for key in selected {
        by_run.entry(key.run_id).or_default().push(key.id);
    }
    let mut rows = Vec::new();
    for (run_id, ids) in by_run {
        rows.extend(reader.run_events_by_id(&run_id, &ids).await?);
    }
    rows.sort_by_key(|row| order[&row.event.id]);
    Ok(rows.into_iter().map(|row| row.event).collect())
}

pub fn archived_run_sql(db: &LocalDb, run: &str) -> String {
    if !db.has_history_catalog() {
        return "0".to_string();
    }
    evicted_run_sql(run)
}

fn evicted_run_sql(run: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM history_tier_runs archived_m
                 JOIN history_tier archived_h ON archived_h.scope_id = archived_m.scope_id
                 WHERE archived_m.run_id = {run} AND archived_h.evicted_at IS NOT NULL)"
    )
}

pub async fn has_history_catalog_conn(conn: &TrackedConnection) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'history_tier_runs'",
            (),
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

pub async fn run_evicted_conn(conn: &TrackedConnection, run_id: &str) -> DbResult<bool> {
    if !has_history_catalog_conn(conn).await? {
        return Ok(false);
    }
    let mut rows = conn
        .query(
            &format!("SELECT 1 WHERE {}", evicted_run_sql("?1")),
            (run_id,),
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

pub fn archived_session_sql(db: &LocalDb, session: &str) -> String {
    if !db.has_history_catalog() {
        return "0".to_string();
    }
    format!(
        "EXISTS (SELECT 1 FROM history_tier_sessions archived_m
                 JOIN history_tier archived_h ON archived_h.scope_id = archived_m.scope_id
                 WHERE archived_m.session_id = {session} AND archived_h.evicted_at IS NOT NULL)"
    )
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventExtras {
    pub reported_model: Option<String>,
    pub selected_model: Option<String>,
    pub change_preview_status: Option<String>,
    pub change_applied_at: Option<i64>,
    pub account_id: Option<String>,
}

const EXTRA_COLUMNS: &str =
    "reported_model, change_preview_status, change_applied_at, account_id, selected_model";
const EXTRA_COLUMN_COUNT: usize = 5;

#[derive(Debug, Clone)]
pub struct HistoryRow {
    pub event: Event,
    pub rowid: i64,
    pub reconstruction: Reconstruction,
    pub extras: EventExtras,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackRef {
    pub scope_id: String,
    pub kind: ScopeKind,
    pub content_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Provenance {
    Hot,
    Pack(PackRef),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistorySource {
    Hot,
    Pack,
}

#[derive(Debug, Clone)]
pub struct Page {
    pub rows: Vec<HistoryRow>,
    pub provenance: Provenance,
    pub fetched: usize,
    pub last_rowid: Option<i64>,
    pub last_chat_key: Option<(i64, i64)>,
}

impl Page {
    fn hot(rows: Vec<HistoryRow>, fetched: usize, last_rowid: Option<i64>) -> Page {
        let last_chat_key = rows
            .iter()
            .map(|row| (i64::from(row.event.sequence), row.rowid))
            .max();
        Page {
            rows,
            provenance: Provenance::Hot,
            fetched,
            last_rowid,
            last_chat_key,
        }
    }

    fn sorted_for_chat(mut self) -> Page {
        sort_run_events(&mut self.rows);
        self
    }

    pub fn into_events(self) -> Vec<Event> {
        self.rows.into_iter().map(|row| row.event).collect()
    }
}

pub(super) fn sort_run_events(rows: &mut [HistoryRow]) {
    rows.sort_by_key(|row| (row.event.sequence, row.rowid));
}

pub struct BodyProjection {
    select_columns: String,
    is_unread: fn(&str) -> bool,
    withhold: fn(&mut Event),
}

impl BodyProjection {
    pub fn new(unread_sql: &str, is_unread: fn(&str) -> bool, withhold: fn(&mut Event)) -> Self {
        let select_columns = EVENT_COLUMNS
            .split(',')
            .map(str::trim)
            .map(|column| match column {
                "data" => format!("CASE WHEN {unread_sql} THEN '' ELSE data END"),
                "data_blob" => format!("CASE WHEN {unread_sql} THEN NULL ELSE data_blob END"),
                other => other.to_string(),
            })
            .collect::<Vec<_>>()
            .join(", ");
        BodyProjection {
            select_columns,
            is_unread,
            withhold,
        }
    }
}

#[derive(Clone, Copy, Default)]
pub struct EventFilter<'a> {
    pub event_types: Option<&'a [&'a str]>,
    pub type_prefix: Option<&'a str>,
    pub bodies: Option<&'a BodyProjection>,
}

impl<'a> EventFilter<'a> {
    pub fn types(event_types: &'a [&'a str]) -> Self {
        EventFilter {
            event_types: Some(event_types),
            ..Default::default()
        }
    }

    pub fn prefixed(type_prefix: &'a str) -> Self {
        EventFilter {
            type_prefix: Some(type_prefix),
            ..Default::default()
        }
    }

    pub fn projecting(bodies: &'a BodyProjection) -> Self {
        EventFilter {
            bodies: Some(bodies),
            ..Default::default()
        }
    }

    fn wants(&self, event_type: &str) -> bool {
        self.event_types
            .is_none_or(|types| types.contains(&event_type))
            && self
                .type_prefix
                .is_none_or(|prefix| event_type.starts_with(prefix))
    }

    pub fn columns(&self) -> String {
        let base = self
            .bodies
            .map_or(EVENT_COLUMNS, |bodies| bodies.select_columns.as_str());
        format!("{base}, {EXTRA_COLUMNS}, rowid")
    }

    // WHY: the unary + keeps event_type out of index selection; without it Turso seeks
    // idx_events_type_run and sorts every event of those types in the database.
    fn type_clause(&self, first: usize) -> (String, Vec<Value>) {
        let mut clause = String::new();
        let mut binds = Vec::new();
        if let Some(types) = self.event_types {
            let placeholders = (0..types.len())
                .map(|offset| format!("?{}", first + offset))
                .collect::<Vec<_>>()
                .join(", ");
            clause.push_str(&format!(" AND +event_type IN ({placeholders})"));
            binds.extend(types.iter().map(|t| Value::Text(t.to_string())));
        }
        if let Some(prefix) = self.type_prefix {
            let bind = first + binds.len();
            clause.push_str(&format!(
                " AND substr(event_type, 1, length(?{bind})) = ?{bind}"
            ));
            binds.push(Value::Text(prefix.to_string()));
        }
        (clause, binds)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum HistoryError {
    #[error(transparent)]
    Db(#[from] DbError),
    #[error("archive offline: {}", path.display())]
    Offline { path: PathBuf },
    #[error("history pack {content_hash} is missing from the archive")]
    Missing { content_hash: String },
    #[error("history pack {content_hash} cannot be fetched: no archive store")]
    NoStore { content_hash: String },
    #[error(transparent)]
    Pack(PackError),
}

impl From<PackError> for HistoryError {
    fn from(error: PackError) -> Self {
        match error {
            PackError::Offline { path } => HistoryError::Offline { path },
            other => HistoryError::Pack(other),
        }
    }
}

impl From<HistoryError> for DbError {
    fn from(error: HistoryError) -> Self {
        match error {
            HistoryError::Db(error) => error,
            other => DbError::internal(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Source {
    Hot,
    Pack(PackRef),
}

fn catalog_row_at(row: &turso::Row, at: usize) -> DbResult<(PackRef, Option<i64>)> {
    let kind = row.text(at + 1)?;
    let kind = ScopeKind::parse(&kind).ok_or_else(|| {
        DbError::internal(format!("history_tier names an unknown scope kind {kind:?}"))
    })?;
    Ok((
        PackRef {
            scope_id: row.text(at)?,
            kind,
            content_hash: row.text(at + 2)?,
        },
        row.opt_i64(at + 3)?,
    ))
}

#[derive(Debug, Clone)]
pub struct HistoryKey {
    pub id: String,
    pub run_id: String,
    pub sequence: i64,
    pub rowid: i64,
}

fn history_key_from_row(row: &turso::Row) -> DbResult<HistoryKey> {
    Ok(HistoryKey {
        id: row.text(0)?,
        run_id: row.text(1)?,
        sequence: row.i64(2)?,
        rowid: row.i64(3)?,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventLocation {
    pub run_id: String,
    pub sequence: i64,
}

#[derive(Debug, Default)]
pub struct ReadSegments {
    pub json: HashMap<String, String>,
    pub pack_runs: HashSet<String>,
}

#[derive(Debug, Clone)]
pub struct PackedVibe {
    pub row: serde_json::Map<String, Json>,
    pub event_created_at: i64,
    pub event_sequence: i64,
}

pub mod statements {
    use super::EventFilter;

    pub fn run_page(filter: &EventFilter<'_>) -> String {
        let (types, _) = filter.type_clause(4);
        format!(
            "SELECT {} FROM events WHERE run_id = ?1 AND rowid > ?2{types} ORDER BY rowid ASC LIMIT ?3",
            filter.columns()
        )
    }

    pub fn run_chat_page(filter: &EventFilter<'_>) -> String {
        let (types, _) = filter.type_clause(5);
        format!(
            "SELECT {} FROM events WHERE run_id = ?1 AND sequence >= ?2 AND (sequence > ?2 OR rowid > ?3) AND typeof(sequence) = 'integer'{types} ORDER BY sequence ASC LIMIT ?4",
            filter.columns()
        )
    }

    pub fn run_window(filter: &EventFilter<'_>) -> String {
        let (types, _) = filter.type_clause(5);
        format!(
            "SELECT {} FROM events WHERE run_id = ?1 AND sequence < ?2 AND sequence >= ?3{types} ORDER BY sequence DESC LIMIT ?4",
            filter.columns()
        )
    }

    pub fn run_sequence() -> String {
        format!(
            "SELECT {} FROM events WHERE run_id = ?1 AND sequence = ?2 LIMIT 1",
            EventFilter::default().columns()
        )
    }

    // WHY: the + on run_id keeps the run guard from redirecting the plan away from the rowid seek.
    pub fn run_rowid() -> String {
        format!(
            "SELECT {} FROM events WHERE rowid = ?2 AND +run_id = ?1",
            EventFilter::default().columns()
        )
    }

    pub fn run_after_sequence() -> String {
        format!(
            "SELECT {} FROM events INDEXED BY idx_events_run_sequence WHERE run_id = ?1 AND sequence > ?2 ORDER BY sequence ASC",
            EventFilter::default().columns()
        )
    }

    // WHY: without INDEXED BY, Turso chooses the run-id index and sorts full bodies.
    pub fn run_slice() -> String {
        format!(
            "SELECT {} FROM events INDEXED BY idx_events_run_sequence WHERE run_id = ?1 ORDER BY sequence ASC LIMIT ?2 OFFSET ?3",
            EventFilter::default().columns()
        )
    }

    pub fn sessions_after_count(session_count: usize) -> String {
        let sessions = (1..=session_count)
            .map(|i| format!("?{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let session_order = (1..=session_count)
            .map(|i| format!("WHEN ?{i} THEN {}", i - 1))
            .collect::<Vec<_>>()
            .join(" ");
        let offset = session_count + 1;
        format!(
            "SELECT {}, pick.run_unknown, pick.run_created_at, pick.run_rowid,
                    pick.sequence_key, pick.session_position
             FROM (
                 SELECT e.rowid AS event_rowid, CASE WHEN r.id IS NULL THEN 1 ELSE 0 END AS run_unknown,
                        r.created_at AS run_created_at, r.rowid AS run_rowid, e.sequence AS sequence_key,
                        CASE e.session_id {session_order} ELSE {session_count} END AS session_position
                 FROM events e
                 LEFT JOIN runs r ON r.id = e.run_id AND r.session_id IN ({sessions})
                 WHERE e.session_id IN ({sessions})
                 ORDER BY run_unknown ASC, run_created_at ASC, run_rowid ASC,
                          sequence_key ASC, session_position ASC, event_rowid ASC
                 LIMIT -1 OFFSET ?{offset}
             ) pick
             CROSS JOIN events e ON e.rowid = pick.event_rowid",
            super::HotRow::columns(Some("e"))
        )
    }
    pub const SESSION_KEYS: &str = "SELECT id, run_id, sequence, rowid FROM events
         WHERE session_id = ?1 AND rowid > ?2 ORDER BY rowid ASC LIMIT ?3";

    pub fn run_ids(count: usize) -> String {
        let placeholders = (0..count)
            .map(|offset| format!("?{}", offset + 2))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "SELECT {} FROM events WHERE id IN ({placeholders}) AND +run_id = ?1",
            EventFilter::default().columns()
        )
    }

    pub fn turn_page(filter: &EventFilter<'_>) -> String {
        let (types, _) = filter.type_clause(4);
        format!(
            "SELECT {} FROM events WHERE turn_id = ?1 AND rowid > ?2{types} ORDER BY rowid ASC LIMIT ?3",
            filter.columns()
        )
    }

    pub const TURN_FIRST_STORAGE: &str = "SELECT COALESCE(storage_mode, 'full') FROM events
         WHERE turn_id = ?1 ORDER BY rowid ASC LIMIT 1";

    pub fn session_page(filter: &EventFilter<'_>, except_run: bool) -> String {
        let first_type = if except_run { 5 } else { 4 };
        let (types, _) = filter.type_clause(first_type);
        let except = if except_run { " AND run_id != ?4" } else { "" };
        format!(
            "SELECT {} FROM events WHERE session_id = ?1 AND rowid > ?2{except}{types} ORDER BY rowid ASC LIMIT ?3",
            filter.columns()
        )
    }

    pub fn session_tail() -> String {
        format!(
            "SELECT {} FROM events WHERE session_id = ?1 ORDER BY rowid DESC LIMIT ?2",
            EventFilter::default().columns()
        )
    }

    pub const LOCATE_EVENT: &str = "SELECT run_id, sequence FROM events WHERE id = ?1";
    // WHY: the + keeps the planner off the run's indexes, which would walk the whole run.
    pub const TURN_START: &str =
        "SELECT MIN(sequence) FROM events WHERE turn_id = ?1 AND +run_id = ?2";
    pub const JOB_RUN_ORDINALS: &str =
        "SELECT id, run_seq, session_id FROM runs WHERE job_id = ?1 ORDER BY run_seq ASC";
    pub const HOT_JOB_RUN_WATERMARKS: &str =
        "SELECT runs.id, (SELECT rowid FROM events WHERE run_id = runs.id ORDER BY rowid DESC LIMIT 1)
         FROM runs WHERE job_id = ?1";

    pub fn run_arrivals(filter: &EventFilter<'_>) -> String {
        let (types, _) = filter.type_clause(3);
        format!(
            "SELECT {} FROM events WHERE run_id = ?1 AND rowid <= ?2{types} ORDER BY rowid DESC",
            filter.columns()
        )
    }

    pub const SESSION_MAX_ROWID: &str = "SELECT MAX(rowid) FROM events WHERE session_id = ?1";
    pub fn run_sources(count: usize) -> String {
        let placeholders = vec!["?"; count].join(", ");
        format!(
            "SELECT r.run_id, h.scope_id, h.kind, h.content_hash, h.evicted_at
             FROM history_tier_runs r
             JOIN history_tier h ON h.scope_id = r.scope_id
             WHERE r.run_id IN ({placeholders})"
        )
    }

    pub fn scope_sources(run_count: usize, session_count: usize) -> String {
        let mut parts = Vec::new();
        if run_count > 0 {
            let placeholders = vec!["?"; run_count].join(", ");
            parts.push(format!(
                "SELECT 'run', r.run_id, h.scope_id, h.kind, h.content_hash, h.evicted_at
                 FROM history_tier_runs r JOIN history_tier h ON h.scope_id = r.scope_id
                 WHERE r.run_id IN ({placeholders})"
            ));
        }
        if session_count > 0 {
            let placeholders = vec!["?"; session_count].join(", ");
            parts.push(format!(
                "SELECT 'session', s.session_id, h.scope_id, h.kind, h.content_hash, h.evicted_at
                 FROM history_tier_sessions s JOIN history_tier h ON h.scope_id = s.scope_id
                 WHERE s.session_id IN ({placeholders})"
            ));
        }
        parts.join(" UNION ALL ")
    }

    pub const SOURCE_OF_TURN: &str = "SELECT h.scope_id, h.kind, h.content_hash, h.evicted_at
         FROM turns t
         JOIN history_tier_runs m ON m.run_id = t.run_id
         JOIN history_tier h ON h.scope_id = m.scope_id
         WHERE t.id = ?1
         UNION ALL
         SELECT h.scope_id, h.kind, h.content_hash, h.evicted_at
         FROM turns t
         JOIN history_tier_sessions m ON m.session_id = t.session_id
         JOIN history_tier h ON h.scope_id = m.scope_id
         WHERE t.id = ?1 AND t.run_id IS NULL";
    pub const SOURCE_OF_SESSION: &str = "SELECT h.scope_id, h.kind, h.content_hash, h.evicted_at
         FROM history_tier_sessions m
         JOIN history_tier h ON h.scope_id = m.scope_id
         WHERE m.session_id = ?1";
}

pub struct HistoryReader<'db> {
    db: &'db LocalDb,
    runs: HashMap<String, Source>,
    packs: HashMap<String, Arc<HistoryPack>>,
    turns: HashMap<String, Source>,
    sessions: HashMap<String, Source>,
}

impl<'db> HistoryReader<'db> {
    pub fn new(db: &'db LocalDb) -> Self {
        HistoryReader {
            db,
            runs: HashMap::new(),
            packs: HashMap::new(),
            turns: HashMap::new(),
            sessions: HashMap::new(),
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn forced(&self) -> Option<HistorySource> {
        self.db.history_source_override()
    }

    #[cfg(not(any(test, feature = "test-utils")))]
    fn forced(&self) -> Option<HistorySource> {
        None
    }

    pub fn is_hot_only(&self) -> bool {
        !self.db.has_history_catalog()
            || self.forced() == Some(HistorySource::Hot)
            || (self.forced() != Some(HistorySource::Pack) && !self.db.has_evicted_history())
    }

    fn pack_sourced(&self, evicted_at: Option<i64>) -> bool {
        match self.forced() {
            Some(HistorySource::Hot) => false,
            Some(HistorySource::Pack) => true,
            None => evicted_at.is_some(),
        }
    }

    pub async fn prime_runs(&mut self, run_ids: &[String]) -> Result<(), HistoryError> {
        let missing: Vec<String> = run_ids
            .iter()
            .filter(|run| !self.runs.contains_key(*run))
            .cloned()
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        if self.is_hot_only() {
            self.runs
                .extend(missing.into_iter().map(|run| (run, Source::Hot)));
            return Ok(());
        }
        for chunk in missing.chunks(RECONSTRUCT_BATCH_ROWS) {
            let rows = self
                .db
                .query_all(
                    statements::run_sources(chunk.len()),
                    chunk.iter().cloned().map(Value::Text).collect::<Vec<_>>(),
                    |row| Ok((row.text(0)?, catalog_row_at(row, 1)?)),
                )
                .await?;
            let mut resolved: HashMap<String, Source> = HashMap::new();
            for (run, (source, evicted_at)) in rows {
                if self.pack_sourced(evicted_at) {
                    resolved.insert(run, Source::Pack(source));
                }
            }
            for run in chunk {
                let source = resolved.remove(run).unwrap_or(Source::Hot);
                self.runs.insert(run.clone(), source);
            }
        }
        Ok(())
    }

    pub async fn prime_sessions_and_runs(
        &mut self,
        session_ids: &[String],
        run_ids: &[String],
    ) -> Result<(), HistoryError> {
        let sessions: Vec<_> = session_ids
            .iter()
            .filter(|id| !self.sessions.contains_key(*id))
            .cloned()
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let runs: Vec<_> = run_ids
            .iter()
            .filter(|id| !self.runs.contains_key(*id))
            .cloned()
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        if self.is_hot_only() {
            self.sessions
                .extend(sessions.into_iter().map(|id| (id, Source::Hot)));
            self.runs
                .extend(runs.into_iter().map(|id| (id, Source::Hot)));
            return Ok(());
        }
        for start in (0..sessions.len().max(runs.len())).step_by(RECONSTRUCT_BATCH_ROWS) {
            let session_chunk = &sessions
                [start.min(sessions.len())..(start + RECONSTRUCT_BATCH_ROWS).min(sessions.len())];
            let run_chunk =
                &runs[start.min(runs.len())..(start + RECONSTRUCT_BATCH_ROWS).min(runs.len())];
            let binds: Vec<_> = run_chunk
                .iter()
                .chain(session_chunk)
                .cloned()
                .map(Value::Text)
                .collect();
            let rows = self
                .db
                .query_all(
                    statements::scope_sources(run_chunk.len(), session_chunk.len()),
                    binds,
                    |row| Ok((row.text(0)?, row.text(1)?, catalog_row_at(row, 2)?)),
                )
                .await?;
            self.sessions
                .extend(session_chunk.iter().cloned().map(|id| (id, Source::Hot)));
            self.runs
                .extend(run_chunk.iter().cloned().map(|id| (id, Source::Hot)));
            for (arm, id, (source, evicted_at)) in rows {
                if self.pack_sourced(evicted_at) {
                    let source = Source::Pack(source);
                    if arm == "session" {
                        self.sessions.insert(id, source);
                    } else {
                        self.runs.insert(id, source);
                    }
                }
            }
        }
        Ok(())
    }

    async fn source_of_run(&mut self, run_id: &str) -> Result<Source, HistoryError> {
        if !self.runs.contains_key(run_id) {
            self.prime_runs(&[run_id.to_string()]).await?;
        }
        Ok(self.runs.get(run_id).cloned().unwrap_or(Source::Hot))
    }

    async fn source_of_scope(&self, sql: &str, id: &str) -> Result<Source, HistoryError> {
        if self.is_hot_only() {
            return Ok(Source::Hot);
        }
        let row = self
            .db
            .query_opt(sql.to_string(), (id.to_string(),), |row| {
                catalog_row_at(row, 0)
            })
            .await?;
        Ok(match row {
            Some((source, evicted_at)) if self.pack_sourced(evicted_at) => Source::Pack(source),
            _ => Source::Hot,
        })
    }

    async fn source_of_turn(&mut self, turn_id: &str) -> Result<Source, HistoryError> {
        if let Some(source) = self.turns.get(turn_id) {
            return Ok(source.clone());
        }
        let source = self
            .source_of_scope(statements::SOURCE_OF_TURN, turn_id)
            .await?;
        self.turns.insert(turn_id.to_string(), source.clone());
        Ok(source)
    }

    async fn source_of_session(&mut self, session_id: &str) -> Result<Source, HistoryError> {
        if let Some(source) = self.sessions.get(session_id) {
            return Ok(source.clone());
        }
        let source = self
            .source_of_scope(statements::SOURCE_OF_SESSION, session_id)
            .await?;
        self.sessions.insert(session_id.to_string(), source.clone());
        Ok(source)
    }

    async fn pack(&mut self, content_hash: &str) -> Result<Arc<HistoryPack>, HistoryError> {
        if let Some(pack) = self.packs.get(content_hash) {
            return Ok(pack.clone());
        }
        let store = self
            .db
            .content_store()
            .ok_or_else(|| HistoryError::NoStore {
                content_hash: content_hash.to_string(),
            })?;
        let bytes = store
            .get(content_hash)
            .await
            .map_err(PackError::from)?
            .ok_or_else(|| match store.local_root() {
                Some(path) => HistoryError::Offline {
                    path: path.to_path_buf(),
                },
                None => HistoryError::Missing {
                    content_hash: content_hash.to_string(),
                },
            })?;
        let pack = Arc::new(HistoryPack::open(bytes)?);
        self.packs.insert(content_hash.to_string(), pack.clone());
        Ok(pack)
    }

    pub async fn hydrate_selected_hot_rows(
        &mut self,
        rows: Vec<HotRow>,
        filter: EventFilter<'_>,
    ) -> Result<Vec<HistoryRow>, HistoryError> {
        let runs: Vec<_> = rows
            .iter()
            .map(|row| row.event.run_id.clone())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        self.prime_runs(&runs).await?;
        let mut hot = Vec::new();
        let mut selected = Vec::new();
        for (index, row) in rows.into_iter().enumerate() {
            match self.source_of_run(&row.event.run_id).await? {
                Source::Hot => {
                    selected.push((index, None));
                    hot.push(row);
                }
                Source::Pack(source) => {
                    let found = self
                        .run_event_by_rowid(&row.event.run_id, row.rowid)
                        .await?
                        .filter(|found| found.event.id == row.event.id);
                    if let Some(found) = found {
                        let found = pack_page(vec![found], filter, source).rows.pop();
                        selected.push((index, found));
                    }
                }
            }
        }
        let mut hot = reconstruct_hot_rows(self.db, hot, filter).await.into_iter();
        Ok(selected
            .into_iter()
            .filter_map(|(_, row)| row.or_else(|| hot.next()))
            .collect())
    }

    // WHY: the predicate must be pure: hot pages visit in sequence order, while a pack visits in
    // rowid order and keeps the earliest match.
    pub async fn find_run_event(
        &mut self,
        run_id: &str,
        filter: EventFilter<'_>,
        matches: impl Fn(&HistoryRow) -> bool,
    ) -> Result<Option<HistoryRow>, HistoryError> {
        match self.source_of_run(run_id).await? {
            Source::Hot => {
                let mut after = None;
                loop {
                    let page = self
                        .run_events_chat_page(run_id, after, RECONSTRUCT_BATCH_ROWS, filter)
                        .await?;
                    let exhausted = page.fetched < RECONSTRUCT_BATCH_ROWS;
                    after = page.last_chat_key;
                    if let Some(row) = page.rows.into_iter().find(&matches) {
                        return Ok(Some(row));
                    }
                    if exhausted || after.is_none() {
                        return Ok(None);
                    }
                }
            }
            Source::Pack(source) => {
                let pack = self.pack(&source.content_hash).await?;
                let mut best: Option<HistoryRow> = None;
                for row in pack_rows(&pack, run_id, i64::MIN) {
                    let row = row?;
                    if !filter.wants(&row.event.event_type) {
                        continue;
                    }
                    let key = (i64::from(row.event.sequence), row.rowid);
                    if best
                        .as_ref()
                        .is_some_and(|best| key >= (i64::from(best.event.sequence), best.rowid))
                    {
                        continue;
                    }
                    let row = pack_page(vec![row], filter, source.clone())
                        .rows
                        .pop()
                        .expect("one selected pack row");
                    if matches(&row) {
                        best = Some(row);
                    }
                }
                Ok(best)
            }
        }
    }

    pub async fn run_events_chat_page(
        &mut self,
        run_id: &str,
        after: Option<(i64, i64)>,
        limit: usize,
        filter: EventFilter<'_>,
    ) -> Result<Page, HistoryError> {
        match self.source_of_run(run_id).await? {
            Source::Hot => {
                let (_, type_binds) = filter.type_clause(5);
                let (sequence, rowid) = after.unwrap_or((i64::MIN, i64::MIN));
                let mut binds = vec![
                    Value::Text(run_id.to_string()),
                    Value::Integer(sequence),
                    Value::Integer(rowid),
                    Value::Integer(limit_bind(limit)),
                ];
                binds.extend(type_binds);
                self.hot_page(statements::run_chat_page(&filter), binds, filter)
                    .await
            }
            Source::Pack(source) => {
                let pack = self.pack(&source.content_hash).await?;
                let mut selected = BTreeMap::new();
                for row in pack_rows(&pack, run_id, i64::MIN) {
                    let row = row?;
                    let key = (i64::from(row.event.sequence), row.rowid);
                    if after.is_some_and(|after| key <= after)
                        || !filter.wants(&row.event.event_type)
                    {
                        continue;
                    }
                    selected.insert(key, row);
                    if selected.len() > limit.max(1) {
                        selected.pop_last();
                    }
                }
                Ok(pack_page(selected.into_values().collect(), filter, source))
            }
        }
    }

    pub async fn run_events_page(
        &mut self,
        run_id: &str,
        after_rowid: i64,
        limit: usize,
        filter: EventFilter<'_>,
    ) -> Result<Page, HistoryError> {
        match self.source_of_run(run_id).await? {
            Source::Hot => {
                let (_, type_binds) = filter.type_clause(4);
                let mut binds = vec![
                    Value::Text(run_id.to_string()),
                    Value::Integer(after_rowid),
                    Value::Integer(limit_bind(limit)),
                ];
                binds.extend(type_binds);
                self.hot_page(statements::run_page(&filter), binds, filter)
                    .await
            }
            Source::Pack(source) => {
                let pack = self.pack(&source.content_hash).await?;
                let mut rows = Vec::new();
                for row in pack_rows(&pack, run_id, after_rowid) {
                    let row = row?;
                    if filter.wants(&row.event.event_type) {
                        rows.push(row);
                        if rows.len() >= limit.max(1) {
                            break;
                        }
                    }
                }
                Ok(pack_page(rows, filter, source))
            }
        }
    }

    pub async fn run_events(
        &mut self,
        run_id: &str,
        filter: EventFilter<'_>,
    ) -> Result<Page, HistoryError> {
        if self.source_of_run(run_id).await? == Source::Hot {
            let (_, type_binds) = filter.type_clause(4);
            let mut binds = vec![
                Value::Text(run_id.to_string()),
                Value::Integer(i64::MIN),
                Value::Integer(-1),
            ];
            binds.extend(type_binds);
            return Ok(self
                .hot_page(statements::run_page(&filter), binds, filter)
                .await?
                .sorted_for_chat());
        }
        let mut all = Vec::new();
        let mut after = i64::MIN;
        let provenance = loop {
            let page = self
                .run_events_page(run_id, after, RECONSTRUCT_BATCH_ROWS, filter)
                .await?;
            let exhausted = page.fetched < RECONSTRUCT_BATCH_ROWS;
            all.extend(page.rows);
            match page.last_rowid {
                Some(last) if !exhausted => after = last,
                _ => break page.provenance,
            }
        };
        let fetched = all.len();
        let last_rowid = all.iter().map(|row| row.rowid).max();
        let last_chat_key = all
            .iter()
            .map(|row| (i64::from(row.event.sequence), row.rowid))
            .max();
        Ok(Page {
            rows: all,
            provenance,
            fetched,
            last_rowid,
            last_chat_key,
        }
        .sorted_for_chat())
    }

    pub async fn run_events_window(
        &mut self,
        run_id: &str,
        below_seq: i64,
        floor_seq: i64,
        limit: usize,
        filter: EventFilter<'_>,
    ) -> Result<Page, HistoryError> {
        match self.source_of_run(run_id).await? {
            Source::Hot => {
                let (_, type_binds) = filter.type_clause(5);
                let mut binds = vec![
                    Value::Text(run_id.to_string()),
                    Value::Integer(below_seq),
                    Value::Integer(floor_seq),
                    Value::Integer(i64::try_from(limit).unwrap_or(i64::MAX)),
                ];
                binds.extend(type_binds);
                self.hot_page(statements::run_window(&filter), binds, filter)
                    .await
            }
            Source::Pack(source) => {
                let pack = self.pack(&source.content_hash).await?;
                let mut rows = pack.run_events(run_id)?;
                rows.retain(|row| {
                    let sequence = i64::from(row.event.sequence);
                    sequence < below_seq
                        && sequence >= floor_seq
                        && filter.wants(&row.event.event_type)
                });
                rows.sort_by_key(|row| std::cmp::Reverse(row.event.sequence));
                rows.truncate(limit);
                Ok(pack_page(rows, filter, source))
            }
        }
    }

    pub async fn run_event_by_rowid(
        &mut self,
        run_id: &str,
        rowid: i64,
    ) -> Result<Option<HistoryRow>, HistoryError> {
        let filter = EventFilter::default();
        let page = match self.source_of_run(run_id).await? {
            Source::Hot => {
                let binds = vec![Value::Text(run_id.to_string()), Value::Integer(rowid)];
                self.hot_page(statements::run_rowid(), binds, filter)
                    .await?
            }
            Source::Pack(source) => {
                let pack = self.pack(&source.content_hash).await?;
                let frame = pack
                    .index()
                    .iter()
                    .filter(|entry| {
                        entry.section == Section::Events
                            && entry.key == run_id
                            && entry.first_rowid <= rowid
                    })
                    .max_by_key(|entry| entry.first_rowid);
                let mut rows = Vec::new();
                if let Some(frame) = frame {
                    for raw in pack
                        .rows_after(Section::Events, run_id, rowid)
                        .take(frame.rows as usize)
                    {
                        let row = decode_event_row(&raw?)?;
                        if row.rowid >= rowid {
                            if row.rowid == rowid && row.event.run_id == run_id {
                                rows.push(row);
                            }
                            break;
                        }
                    }
                }
                pack_page(rows, filter, source)
            }
        };
        Ok(page.rows.into_iter().next())
    }

    pub async fn run_event_by_sequence(
        &mut self,
        run_id: &str,
        sequence: i64,
    ) -> Result<Option<HistoryRow>, HistoryError> {
        let filter = EventFilter::default();
        let page = match self.source_of_run(run_id).await? {
            Source::Hot => {
                let binds = vec![Value::Text(run_id.to_string()), Value::Integer(sequence)];
                self.hot_page(statements::run_sequence(), binds, filter)
                    .await?
            }
            Source::Pack(source) => {
                let pack = self.pack(&source.content_hash).await?;
                let mut rows = pack.run_events(run_id)?;
                rows.retain(|row| i64::from(row.event.sequence) == sequence);
                rows.truncate(1);
                pack_page(rows, filter, source)
            }
        };
        Ok(page.rows.into_iter().next())
    }

    pub async fn run_events_after_sequence(
        &mut self,
        run_id: &str,
        after_seq: i64,
    ) -> Result<Vec<HistoryRow>, HistoryError> {
        let filter = EventFilter::default();
        let mut rows = match self.source_of_run(run_id).await? {
            Source::Hot => {
                let binds = vec![Value::Text(run_id.to_string()), Value::Integer(after_seq)];
                self.hot_page(statements::run_after_sequence(), binds, filter)
                    .await?
                    .rows
            }
            Source::Pack(source) => {
                let pack = self.pack(&source.content_hash).await?;
                let mut rows = pack.run_events(run_id)?;
                rows.retain(|row| i64::from(row.event.sequence) > after_seq);
                pack_page(rows, filter, source).rows
            }
        };
        rows.sort_by_key(|row| (row.event.sequence, row.rowid));
        Ok(rows)
    }

    pub async fn run_events_slice(
        &mut self,
        run_id: &str,
        limit: i64,
        offset: i64,
    ) -> Result<Page, HistoryError> {
        let filter = EventFilter::default();
        match self.source_of_run(run_id).await? {
            Source::Hot => {
                self.hot_page(
                    statements::run_slice(),
                    vec![
                        Value::Text(run_id.to_string()),
                        Value::Integer(limit),
                        Value::Integer(offset),
                    ],
                    filter,
                )
                .await
            }
            Source::Pack(source) => {
                let pack = self.pack(&source.content_hash).await?;
                let mut rows = pack.run_events(run_id)?;
                rows.sort_by_key(|row| (row.event.sequence, row.rowid));
                let take = if limit < 0 {
                    usize::MAX
                } else {
                    usize::try_from(limit).unwrap_or(usize::MAX)
                };
                let rows = rows
                    .into_iter()
                    .skip(usize::try_from(offset.max(0)).unwrap_or(usize::MAX))
                    .take(take)
                    .collect();
                Ok(pack_page(rows, filter, source))
            }
        }
    }

    pub async fn hot_sessions_after_count(
        &self,
        session_ids: &[String],
        offset: i64,
    ) -> Result<Option<Page>, HistoryError> {
        if !self.is_hot_only() {
            return Ok(None);
        }
        if session_ids.is_empty() {
            return Ok(Some(Page::hot(Vec::new(), 0, None)));
        }
        let mut binds: Vec<Value> = session_ids.iter().cloned().map(Value::Text).collect();
        binds.push(Value::Integer(offset));
        let mut selected = self
            .db
            .query_all(
                statements::sessions_after_count(session_ids.len()),
                binds,
                |row| {
                    let i = HotRow::COLUMN_COUNT;
                    let key = (
                        row.i64(i)?,
                        row.opt_i64(i + 1)?,
                        row.opt_i64(i + 2)?,
                        row.i64(i + 3)?,
                        row.i64(i + 4)?,
                        row.i64(EVENT_COLUMN_COUNT + EXTRA_COLUMN_COUNT)?,
                    );
                    Ok((key, select_hot_row(row)?))
                },
            )
            .await?;
        selected.sort_by_key(|(key, _)| *key);
        let mut page = HotPage::default();
        for (_, row) in selected {
            page.push(row);
        }
        Ok(Some(
            page.reconstruct(self.db, EventFilter::default()).await,
        ))
    }

    pub async fn session_event_keys(
        &mut self,
        session_id: &str,
    ) -> Result<Vec<HistoryKey>, HistoryError> {
        match self.source_of_session(session_id).await? {
            Source::Hot => {
                let mut all = Vec::new();
                let mut after = i64::MIN;
                loop {
                    let keys = self
                        .db
                        .query_all(
                            statements::SESSION_KEYS,
                            vec![
                                Value::Text(session_id.to_string()),
                                Value::Integer(after),
                                Value::Integer(RECONSTRUCT_BATCH_ROWS as i64),
                            ],
                            history_key_from_row,
                        )
                        .await?;
                    let count = keys.len();
                    if let Some(last) = keys.last() {
                        after = last.rowid;
                    }
                    all.extend(keys);
                    if count < RECONSTRUCT_BATCH_ROWS {
                        break;
                    }
                }
                Ok(all)
            }
            Source::Pack(source) => {
                let pack = self.pack(&source.content_hash).await?;
                let mut keys = Vec::new();
                for run in pack.manifest().runs_of_session(session_id) {
                    for row in pack.run_events(&run.id)? {
                        if row.event.session_id.as_deref() == Some(session_id) {
                            keys.push(HistoryKey {
                                id: row.event.id,
                                run_id: row.event.run_id,
                                sequence: i64::from(row.event.sequence),
                                rowid: row.rowid,
                            });
                        }
                    }
                }
                keys.sort_by_key(|key| key.rowid);
                Ok(keys)
            }
        }
    }

    pub async fn run_events_by_id(
        &mut self,
        run_id: &str,
        ids: &[String],
    ) -> Result<Vec<HistoryRow>, HistoryError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        const CHUNK: usize = 256;
        let filter = EventFilter::default();
        let mut rows = match self.source_of_run(run_id).await? {
            Source::Hot => {
                let mut rows = Vec::new();
                for chunk in ids.chunks(CHUNK) {
                    let mut binds = vec![Value::Text(run_id.to_string())];
                    binds.extend(chunk.iter().cloned().map(Value::Text));
                    let sql = statements::run_ids(chunk.len());
                    rows.extend(self.hot_page(sql, binds, filter).await?.rows);
                }
                rows
            }
            Source::Pack(source) => {
                let wanted: HashSet<&str> = ids.iter().map(String::as_str).collect();
                let pack = self.pack(&source.content_hash).await?;
                let mut rows = pack.run_events(run_id)?;
                rows.retain(|row| wanted.contains(row.event.id.as_str()));
                pack_page(rows, filter, source).rows
            }
        };
        rows.sort_by_key(|row| row.rowid);
        Ok(rows)
    }

    pub async fn locate_event(
        &mut self,
        run_ids: &[String],
        event_id: &str,
    ) -> Result<Option<EventLocation>, HistoryError> {
        self.prime_runs(run_ids).await?;
        let mut any_hot = false;
        for run_id in run_ids {
            match self.runs.get(run_id).cloned().unwrap_or(Source::Hot) {
                Source::Hot => any_hot = true,
                Source::Pack(source) => {
                    let pack = self.pack(&source.content_hash).await?;
                    for row in pack.rows(Section::Events, run_id) {
                        let row = row?;
                        if row.get("id").and_then(Json::as_str) == Some(event_id) {
                            let sequence = row.get("sequence").and_then(Json::as_i64);
                            return Ok(sequence.map(|sequence| EventLocation {
                                run_id: run_id.clone(),
                                sequence,
                            }));
                        }
                    }
                }
            }
        }
        if !any_hot {
            return Ok(None);
        }
        let found = self
            .db
            .query_opt(statements::LOCATE_EVENT, (event_id.to_string(),), |row| {
                Ok((row.text(0)?, row.i64(1)?))
            })
            .await?;
        Ok(found.and_then(|(run_id, sequence)| {
            run_ids
                .contains(&run_id)
                .then_some(EventLocation { run_id, sequence })
        }))
    }

    // WHY: archival rewrites an execution's rows together and in order, so a turn's first row
    // answers for the turn without reading every body in it.
    pub async fn turn_rewritten(&mut self, turn_id: &str) -> Result<bool, HistoryError> {
        if self.source_of_turn(turn_id).await? != Source::Hot {
            return Ok(true);
        }
        let first = self
            .db
            .query_opt(
                statements::TURN_FIRST_STORAGE,
                (turn_id.to_string(),),
                |row| row.text(0),
            )
            .await?;
        Ok(first.is_some_and(|mode| mode != "full"))
    }

    pub async fn turn_events(&mut self, turn_id: &str) -> Result<Page, HistoryError> {
        self.turn_events_matching(turn_id, EventFilter::default())
            .await
    }

    pub async fn turn_events_matching(
        &mut self,
        turn_id: &str,
        filter: EventFilter<'_>,
    ) -> Result<Page, HistoryError> {
        let mut page = match self.source_of_turn(turn_id).await? {
            Source::Hot => {
                let (_, type_binds) = filter.type_clause(4);
                let mut binds = vec![
                    Value::Text(turn_id.to_string()),
                    Value::Integer(i64::MIN),
                    Value::Integer(-1),
                ];
                binds.extend(type_binds);
                self.hot_page(statements::turn_page(&filter), binds, filter)
                    .await?
            }
            Source::Pack(source) => {
                let pack = self.pack(&source.content_hash).await?;
                let run_ids: Vec<String> = pack
                    .manifest()
                    .runs_of_turn(turn_id)
                    .map(|run| run.id.clone())
                    .collect();
                let mut rows = Vec::new();
                for run_id in run_ids {
                    rows.extend(pack.run_events(&run_id)?.into_iter().filter(|row| {
                        row.event.turn_id.as_deref() == Some(turn_id)
                            && filter.wants(&row.event.event_type)
                    }));
                }
                pack_page(rows, filter, source)
            }
        };
        self.sort_across_runs(&mut page.rows).await?;
        page.last_rowid = page.rows.iter().map(|row| row.rowid).max();
        Ok(page)
    }

    pub async fn turn_start_sequence(
        &mut self,
        turn_id: &str,
        run_id: &str,
    ) -> Result<Option<i64>, HistoryError> {
        match self.source_of_run(run_id).await? {
            Source::Hot => Ok(self
                .db
                .query_one(
                    statements::TURN_START,
                    (turn_id.to_string(), run_id.to_string()),
                    |row| row.opt_i64(0),
                )
                .await?),
            Source::Pack(source) => {
                let pack = self.pack(&source.content_hash).await?;
                Ok(pack
                    .run_events(run_id)?
                    .iter()
                    .filter(|row| row.event.turn_id.as_deref() == Some(turn_id))
                    .map(|row| i64::from(row.event.sequence))
                    .min())
            }
        }
    }

    pub async fn session_events_page(
        &mut self,
        session_id: &str,
        except_run: Option<&str>,
        after_rowid: i64,
        limit: usize,
        filter: EventFilter<'_>,
    ) -> Result<Page, HistoryError> {
        match self.source_of_session(session_id).await? {
            Source::Hot => {
                let first_type = if except_run.is_some() { 5 } else { 4 };
                let (_, type_binds) = filter.type_clause(first_type);
                let mut binds = vec![
                    Value::Text(session_id.to_string()),
                    Value::Integer(after_rowid),
                    Value::Integer(limit_bind(limit)),
                ];
                if let Some(run) = except_run {
                    binds.push(Value::Text(run.to_string()));
                }
                binds.extend(type_binds);
                self.hot_page(
                    statements::session_page(&filter, except_run.is_some()),
                    binds,
                    filter,
                )
                .await
            }
            Source::Pack(source) => {
                let pack = self.pack(&source.content_hash).await?;
                let rows =
                    pack_session_page(&pack, session_id, except_run, after_rowid, limit, filter)?;
                Ok(pack_page(rows, filter, source))
            }
        }
    }

    pub async fn session_events_after(
        &mut self,
        session_id: &str,
        except_run: Option<&str>,
        after_rowid: i64,
        filter: EventFilter<'_>,
    ) -> Result<Page, HistoryError> {
        if self.source_of_session(session_id).await? == Source::Hot {
            let (_, type_binds) = filter.type_clause(if except_run.is_some() { 5 } else { 4 });
            let mut binds = vec![
                Value::Text(session_id.to_string()),
                Value::Integer(after_rowid),
                Value::Integer(-1),
            ];
            if let Some(run) = except_run {
                binds.push(Value::Text(run.to_string()));
            }
            binds.extend(type_binds);
            return self
                .hot_page(
                    statements::session_page(&filter, except_run.is_some()),
                    binds,
                    filter,
                )
                .await;
        }
        let mut all = Vec::new();
        let mut after = after_rowid;
        let provenance = loop {
            let page = self
                .session_events_page(
                    session_id,
                    except_run,
                    after,
                    RECONSTRUCT_BATCH_ROWS,
                    filter,
                )
                .await?;
            let exhausted = page.fetched < RECONSTRUCT_BATCH_ROWS;
            all.extend(page.rows);
            match page.last_rowid {
                Some(last) if !exhausted => after = last,
                _ => break page.provenance,
            }
        };
        let fetched = all.len();
        let last_rowid = all.iter().map(|row| row.rowid).max();
        let last_chat_key = all
            .iter()
            .map(|row| (i64::from(row.event.sequence), row.rowid))
            .max();
        Ok(Page {
            rows: all,
            provenance,
            fetched,
            last_rowid,
            last_chat_key,
        })
    }

    pub async fn session_events(
        &mut self,
        session_id: &str,
        except_run: Option<&str>,
        filter: EventFilter<'_>,
    ) -> Result<Page, HistoryError> {
        let mut page = self
            .session_events_after(session_id, except_run, i64::MIN, filter)
            .await?;
        self.sort_across_runs(&mut page.rows).await?;
        Ok(page)
    }

    pub async fn session_tail(
        &mut self,
        session_id: &str,
        limit: usize,
    ) -> Result<Page, HistoryError> {
        let filter = EventFilter::default();
        let mut page = match self.source_of_session(session_id).await? {
            Source::Hot => {
                let binds = vec![
                    Value::Text(session_id.to_string()),
                    Value::Integer(limit_bind(limit)),
                ];
                self.hot_page(statements::session_tail(), binds, filter)
                    .await?
            }
            Source::Pack(source) => {
                let pack = self.pack(&source.content_hash).await?;
                let mut rows = pack_session_rows(&pack, session_id, None)?;
                let skip = rows.len().saturating_sub(limit);
                rows.drain(..skip);
                pack_page(rows, filter, source)
            }
        };
        page.rows.sort_by_key(|row| row.rowid);
        Ok(page)
    }

    async fn sort_across_runs(&self, rows: &mut [HistoryRow]) -> Result<(), HistoryError> {
        let mut first_rowids = HashMap::new();
        for row in rows.iter() {
            let first = first_rowids
                .entry(row.event.run_id.as_str())
                .or_insert(row.rowid);
            *first = (*first).min(row.rowid);
        }
        if first_rowids.len() <= 1 {
            sort_run_events(rows);
            return Ok(());
        }
        let runs: Vec<_> = first_rowids.keys().copied().collect();
        let mut positions = HashMap::new();
        for chunk in runs.chunks(RECONSTRUCT_BATCH_ROWS) {
            let placeholders = vec!["?"; chunk.len()].join(", ");
            positions.extend(self.db.query_all(
                format!("SELECT id, job_id, run_seq, created_at, rowid FROM runs WHERE id IN ({placeholders})"),
                chunk.iter().map(|id| Value::Text((*id).to_string())).collect::<Vec<_>>(),
                |row| Ok((row.text(0)?, (row.opt_text(1)?, row.opt_i64(2)?, row.i64(3)?, row.i64(4)?))),
            ).await?);
        }
        let unknown_runs: HashMap<String, i64> = first_rowids
            .into_iter()
            .map(|(id, first)| (id.to_string(), first))
            .collect();
        rows.sort_by(|left, right| {
            let key = |row: &HistoryRow| {
                let run = row.event.run_id.as_str();
                let position = positions.get(run);
                (
                    position.and_then(|p| p.0.as_deref()),
                    position.and_then(|p| p.1),
                    position.map_or(i64::MAX, |p| p.2),
                    position.map_or(unknown_runs[run], |p| p.3),
                    row.event.sequence,
                    row.rowid,
                )
            };
            key(left).cmp(&key(right))
        });
        Ok(())
    }

    pub async fn run_arrivals(
        &mut self,
        run_id: &str,
        after: i64,
        through: i64,
        filter: EventFilter<'_>,
    ) -> Result<Vec<HistoryRow>, HistoryError> {
        if after >= through || filter.event_types.is_some_and(<[_]>::is_empty) {
            return Ok(Vec::new());
        }
        match self.source_of_run(run_id).await? {
            Source::Hot => {
                let sql = statements::run_arrivals(&filter);
                let mut binds = vec![Value::Text(run_id.to_string()), Value::Integer(through)];
                binds.extend(filter.type_clause(3).1);
                // WHY: Turso seeks into the run's index but cannot seek its implicit rowid suffix.
                // Walk from the newest row and stop directly instead of filtering the old prefix.
                let raw = self
                    .db
                    .read(move |conn| {
                        Box::pin(async move {
                            let mut rows = conn.query(sql, binds).await?;
                            let mut selected = Vec::new();
                            while let Some(row) = rows.next().await? {
                                if row.i64(HotRow::COLUMN_COUNT - 1)? <= after {
                                    break;
                                }
                                if let Some(row) = select_hot_row(&row)?.2 {
                                    selected.push(row);
                                }
                            }
                            Ok(selected)
                        })
                    })
                    .await?;
                Ok(reconstruct_hot_rows(self.db, raw, filter).await)
            }
            Source::Pack(source) => {
                let pack = self.pack(&source.content_hash).await?;
                let mut rows = Vec::new();
                for row in pack_rows(&pack, run_id, after) {
                    let row = row?;
                    if row.rowid > through {
                        break;
                    }
                    if filter.wants(&row.event.event_type) {
                        rows.push(row);
                    }
                }
                Ok(pack_page(rows, filter, source).rows)
            }
        }
    }

    pub async fn hot_job_run_watermarks(
        &self,
        job_id: &str,
    ) -> Result<HashMap<String, i64>, HistoryError> {
        let rows = self
            .db
            .query_all(
                statements::HOT_JOB_RUN_WATERMARKS,
                (job_id.to_string(),),
                |row| Ok((row.text(0)?, row.opt_i64(1)?)),
            )
            .await?;
        Ok(rows
            .into_iter()
            .filter_map(|(run, rowid)| Some((run, rowid?)))
            .collect())
    }

    pub async fn overlay_packed_run_watermarks(
        &mut self,
        run_ids: &[String],
        watermarks: &mut HashMap<String, i64>,
    ) -> Result<(), HistoryError> {
        let mut groups = HashMap::<String, HashSet<&str>>::new();
        for run_id in run_ids {
            if let Source::Pack(source) = self.source_of_run(run_id).await? {
                watermarks.remove(run_id);
                groups
                    .entry(source.content_hash)
                    .or_default()
                    .insert(run_id);
            }
        }
        for (content_hash, runs) in groups {
            let pack = self.pack(&content_hash).await?;
            watermarks.extend(
                pack.manifest()
                    .runs
                    .iter()
                    .filter(|run| runs.contains(run.id.as_str()))
                    .filter_map(|run| Some((run.id.clone(), run.max_rowid?))),
            );
        }
        Ok(())
    }

    pub async fn session_max_rowid(
        &mut self,
        session_id: &str,
    ) -> Result<Option<i64>, HistoryError> {
        match self.source_of_session(session_id).await? {
            Source::Hot => Ok(self
                .db
                .query_one(
                    statements::SESSION_MAX_ROWID,
                    (session_id.to_string(),),
                    |row| row.opt_i64(0),
                )
                .await?),
            Source::Pack(source) => {
                let pack = self.pack(&source.content_hash).await?;
                Ok(pack
                    .manifest()
                    .sessions
                    .iter()
                    .find(|session| session.id == session_id)
                    .and_then(|session| session.max_rowid))
            }
        }
    }

    pub async fn read_segments(
        &mut self,
        events: &[(String, String)],
    ) -> Result<ReadSegments, HistoryError> {
        const CHUNK: usize = 400;
        let mut found = ReadSegments::default();
        let runs: Vec<String> = events
            .iter()
            .map(|(run, _)| run.clone())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        self.prime_runs(&runs).await?;

        let mut hot_ids = Vec::new();
        let mut pack_wanted: HashMap<String, (String, HashSet<&str>)> = HashMap::new();
        for (run, event) in events {
            match self.runs.get(run).cloned().unwrap_or(Source::Hot) {
                Source::Hot => hot_ids.push(event.clone()),
                Source::Pack(source) => {
                    pack_wanted
                        .entry(run.clone())
                        .or_insert_with(|| (source.content_hash, HashSet::new()))
                        .1
                        .insert(event.as_str());
                }
            }
        }
        for chunk in hot_ids.chunks(CHUNK) {
            let placeholders = vec!["?"; chunk.len()].join(", ");
            let rows = self
                .db
                .query_all(
                    format!(
                        "SELECT event_id, segments_json FROM event_read_tokens
                         WHERE event_id IN ({placeholders})"
                    ),
                    chunk.iter().cloned().map(Value::Text).collect::<Vec<_>>(),
                    |row| Ok((row.text(0)?, row.text(1)?)),
                )
                .await?;
            found.json.extend(rows);
        }
        for (run, (content_hash, wanted)) in pack_wanted {
            let pack = self.pack(&content_hash).await?;
            for row in pack.rows(Section::EventReadTokens, &run) {
                let row = row?;
                let Some(event) = row.get("event_id").and_then(Json::as_str) else {
                    continue;
                };
                if !wanted.contains(event) {
                    continue;
                }
                if let Some(json) = row.get("segments_json").and_then(Json::as_str) {
                    found.json.insert(event.to_string(), json.to_string());
                }
            }
            found.pack_runs.insert(run);
        }
        Ok(found)
    }

    pub async fn session_packed_vibes(
        &mut self,
        session_id: &str,
    ) -> Result<Option<Vec<PackedVibe>>, HistoryError> {
        let Source::Pack(source) = self.source_of_session(session_id).await? else {
            return Ok(None);
        };
        let pack = self.pack(&source.content_hash).await?;
        Ok(Some(pack_session_vibes(&pack, session_id)?))
    }

    // WHY: Turso plans +event_type IN () as a walk of every event, so an empty type set is answered
    // here without a statement.
    async fn hot_page(
        &self,
        sql: String,
        binds: Vec<Value>,
        filter: EventFilter<'_>,
    ) -> Result<Page, HistoryError> {
        if filter.event_types.is_some_and(<[_]>::is_empty) {
            return Ok(HotPage::default().reconstruct(self.db, filter).await);
        }
        let selected = self.db.query_all(sql, binds, select_hot_row).await?;
        let mut raw = HotPage::default();
        for row in selected {
            raw.push(row);
        }
        Ok(raw.reconstruct(self.db, filter).await)
    }
}

#[derive(Default)]
pub struct HotPage {
    pub rows: Vec<HotRow>,
    pub fetched: usize,
    pub last_rowid: Option<i64>,
    pub last_chat_key: Option<(i64, i64)>,
}

impl HotPage {
    fn push(&mut self, (rowid, sequence, row): (i64, Option<i64>, Option<HotRow>)) {
        self.fetched += 1;
        if let Some(sequence) = sequence {
            let key = (sequence, rowid);
            self.last_chat_key = Some(self.last_chat_key.map_or(key, |last| last.max(key)));
        }
        self.last_rowid = Some(self.last_rowid.map_or(rowid, |last| last.max(rowid)));
        if let Some(row) = row {
            self.rows.push(row);
        }
    }

    pub async fn reconstruct(self, db: &LocalDb, filter: EventFilter<'_>) -> Page {
        let mut page = Page::hot(
            reconstruct_hot_rows(db, self.rows, filter).await,
            self.fetched,
            self.last_rowid,
        );
        page.last_chat_key = self.last_chat_key;
        page
    }
}

pub struct HotRow {
    pub event: Event,
    pub rowid: i64,
    pub extras: EventExtras,
}

impl HotRow {
    pub const COLUMN_COUNT: usize = EVENT_COLUMN_COUNT + EXTRA_COLUMN_COUNT + 1;

    pub fn columns(alias: Option<&str>) -> String {
        let columns = format!("{EVENT_COLUMNS}, {EXTRA_COLUMNS}, rowid");
        columns
            .split(',')
            .map(str::trim)
            .map(|column| match alias {
                Some(alias) => format!("{alias}.{column}"),
                None => column.to_string(),
            })
            .collect::<Vec<_>>()
            .join(", ")
    }

    pub fn from_row(row: &turso::Row) -> DbResult<Self> {
        Self::from_row_at(row, 0)
    }

    pub fn from_row_at(row: &turso::Row, offset: usize) -> DbResult<Self> {
        Ok(Self {
            event: event_from_row_at(row, offset)?,
            rowid: row.i64(offset + EVENT_COLUMN_COUNT + EXTRA_COLUMN_COUNT)?,
            extras: EventExtras {
                reported_model: row.opt_text(offset + EVENT_COLUMN_COUNT)?,
                change_preview_status: row.opt_text(offset + EVENT_COLUMN_COUNT + 1)?,
                change_applied_at: row.opt_i64(offset + EVENT_COLUMN_COUNT + 2)?,
                account_id: row.opt_text(offset + EVENT_COLUMN_COUNT + 3)?,
                selected_model: row.opt_text(offset + EVENT_COLUMN_COUNT + 4)?,
            },
        })
    }
}

// WHY: selection must not acquire another connection or fetch archive bytes; reconstruction runs
// only after this checkout is released.
pub async fn gather_hot_page(
    conn: &TrackedConnection,
    sql: &str,
    binds: Vec<Value>,
) -> DbResult<HotPage> {
    let mut rows = conn.query(sql, binds).await?;
    let mut page = HotPage::default();
    while let Some(row) = rows.next().await? {
        page.push(select_hot_row(&row)?);
    }
    Ok(page)
}

fn select_hot_row(row: &turso::Row) -> DbResult<(i64, Option<i64>, Option<HotRow>)> {
    let rowid = row.i64(EVENT_COLUMN_COUNT + EXTRA_COLUMN_COUNT)?;
    let hot = match event_from_row(row) {
        Ok(event) => Some(HotRow {
            event,
            rowid,
            extras: extras_from_row(row)?,
        }),
        Err(_) => None,
    };
    Ok((rowid, row.i64(3).ok(), hot))
}

fn extras_from_row(row: &turso::Row) -> DbResult<EventExtras> {
    Ok(EventExtras {
        reported_model: row.opt_text(EVENT_COLUMN_COUNT)?,
        change_preview_status: row.opt_text(EVENT_COLUMN_COUNT + 1)?,
        change_applied_at: row.opt_i64(EVENT_COLUMN_COUNT + 2)?,
        account_id: row.opt_text(EVENT_COLUMN_COUNT + 3)?,
        selected_model: row.opt_text(EVENT_COLUMN_COUNT + 4)?,
    })
}

fn limit_bind(limit: usize) -> i64 {
    i64::try_from(limit.max(1)).unwrap_or(i64::MAX)
}

pub async fn reconstruct_hot_rows(
    db: &LocalDb,
    rows: Vec<HotRow>,
    filter: EventFilter<'_>,
) -> Vec<HistoryRow> {
    let mut rows = rows.into_iter();
    let mut all = Vec::new();
    loop {
        let batch: Vec<_> = rows.by_ref().take(RECONSTRUCT_BATCH_ROWS).collect();
        if batch.is_empty() {
            break;
        }
        all.extend(reconstruct_hot_batch(db, batch, filter).await);
    }
    all
}

async fn reconstruct_hot_batch(
    db: &LocalDb,
    rows: Vec<HotRow>,
    filter: EventFilter<'_>,
) -> Vec<HistoryRow> {
    let mut events = Vec::with_capacity(rows.len());
    let mut keys = Vec::with_capacity(rows.len());
    for row in rows {
        let mut event = row.event;
        if let Some(bodies) = filter.bodies {
            if (bodies.is_unread)(&event.event_type) {
                (bodies.withhold)(&mut event);
            }
        }
        events.push(event);
        keys.push((row.rowid, row.extras));
    }
    reconstruct_events_reporting(db, events)
        .await
        .into_iter()
        .zip(keys)
        .map(|((mut event, reconstruction), (rowid, extras))| {
            if !reconstruction.is_unresolved() {
                event.data_blob = None;
            }
            HistoryRow {
                event,
                rowid,
                reconstruction,
                extras,
            }
        })
        .collect()
}

fn pack_rows<'p>(
    pack: &'p HistoryPack,
    run_id: &'p str,
    after_rowid: i64,
) -> impl Iterator<Item = Result<HistoryRow, PackError>> + 'p {
    pack.rows_after(Section::Events, run_id, after_rowid)
        .filter_map(
            move |row| match row.and_then(|row| decode_event_row(&row)) {
                Ok(row) if row.rowid <= after_rowid => None,
                other => Some(other),
            },
        )
}

// WHY: filter after merging: seeking a matching head in each run first could decode a whole
// filtered-out run before an earlier page returns.
fn pack_session_page(
    pack: &HistoryPack,
    session_id: &str,
    except_run: Option<&str>,
    after_rowid: i64,
    limit: usize,
    filter: EventFilter<'_>,
) -> Result<Vec<HistoryRow>, PackError> {
    let mut cursors: Vec<_> = pack
        .manifest()
        .runs_of_session(session_id)
        .filter(|run| Some(run.id.as_str()) != except_run)
        .map(|run| pack_rows(pack, &run.id, after_rowid))
        .collect();
    let mut heads = Vec::with_capacity(cursors.len());
    let mut order = BinaryHeap::new();
    for (index, cursor) in cursors.iter_mut().enumerate() {
        let head = cursor.next().transpose()?;
        if let Some(row) = &head {
            order.push(Reverse((row.rowid, index)));
        }
        heads.push(head);
    }
    let mut rows = Vec::new();
    while let Some(Reverse((_, index))) = order.pop() {
        let row = heads[index].take().expect("queued cursor has a head");
        if row.event.session_id.as_deref() == Some(session_id)
            && filter.wants(&row.event.event_type)
        {
            rows.push(row);
            if rows.len() == limit.max(1) {
                // WHY: peeking into the next frame after the page fills would inflate a frame no
                // caller asked for.
                break;
            }
        }
        let head = cursors[index].next().transpose()?;
        if let Some(row) = &head {
            order.push(Reverse((row.rowid, index)));
        }
        heads[index] = head;
    }
    Ok(rows)
}

fn pack_session_rows(
    pack: &HistoryPack,
    session_id: &str,
    except_run: Option<&str>,
) -> Result<Vec<HistoryRow>, PackError> {
    let mut rows = Vec::new();
    let run_ids: Vec<&str> = pack
        .manifest()
        .runs_of_session(session_id)
        .map(|run| run.id.as_str())
        .filter(|run| Some(*run) != except_run)
        .collect();
    for run_id in run_ids {
        rows.extend(
            pack.run_events(run_id)?
                .into_iter()
                .filter(|row| row.event.session_id.as_deref() == Some(session_id)),
        );
    }
    rows.sort_by_key(|row| row.rowid);
    Ok(rows)
}

fn pack_session_vibes(pack: &HistoryPack, session_id: &str) -> Result<Vec<PackedVibe>, PackError> {
    let text = |row: &serde_json::Map<String, Json>, column: &str| {
        row.get(column).and_then(Json::as_str).map(str::to_string)
    };
    let mut vibes = Vec::new();
    for run in &pack.manifest().runs {
        let mut found = Vec::new();
        for row in pack.rows(Section::EventVibes, &run.id) {
            let row = row?;
            if text(&row, "session_id").as_deref() == Some(session_id) {
                found.push(row);
            }
        }
        if found.is_empty() {
            continue;
        }
        let wanted: HashSet<String> = found
            .iter()
            .filter_map(|row| text(row, "event_id"))
            .collect();
        let mut order: HashMap<String, (i64, i64)> = HashMap::new();
        for row in pack.rows(Section::Events, &run.id) {
            let row = row?;
            let Some(id) = text(&row, "id").filter(|id| wanted.contains(id)) else {
                continue;
            };
            let created_at = row.get("created_at").and_then(Json::as_i64);
            let sequence = row.get("sequence").and_then(Json::as_i64);
            if let (Some(created_at), Some(sequence)) = (created_at, sequence) {
                order.insert(id, (created_at, sequence));
            }
        }
        for row in found {
            let key = text(&row, "event_id").and_then(|id| order.get(&id).copied());
            if let Some((event_created_at, event_sequence)) = key {
                vibes.push(PackedVibe {
                    row,
                    event_created_at,
                    event_sequence,
                });
            }
        }
    }
    vibes.sort_by_key(|vibe| (vibe.event_created_at, vibe.event_sequence));
    Ok(vibes)
}

fn pack_page(mut rows: Vec<HistoryRow>, filter: EventFilter<'_>, source: PackRef) -> Page {
    if let Some(bodies) = filter.bodies {
        for row in rows.iter_mut() {
            if (bodies.is_unread)(&row.event.event_type) {
                (bodies.withhold)(&mut row.event);
                row.reconstruction = Reconstruction::Stored;
            }
        }
    }
    let mut events: Vec<Event> = rows.iter().map(|row| row.event.clone()).collect();
    let withheld = withhold_pack_rows_reporting(&mut events);
    for ((row, event), incident) in rows.iter_mut().zip(events).zip(withheld) {
        row.event = event;
        if incident.is_some() {
            row.reconstruction = Reconstruction::Withheld;
            row.event.data_blob = None;
        }
    }
    let fetched = rows.len();
    let last_rowid = rows.iter().map(|row| row.rowid).max();
    let last_chat_key = rows
        .iter()
        .map(|row| (i64::from(row.event.sequence), row.rowid))
        .max();
    Page {
        rows,
        provenance: Provenance::Pack(source),
        fetched,
        last_rowid,
        last_chat_key,
    }
}

#[cfg(test)]
#[path = "history_tests.rs"]
mod tests;
