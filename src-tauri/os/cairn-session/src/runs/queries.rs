use crate::agent_process::stream::TranscriptEvent as StoredTranscriptEvent;
use crate::runs::read_tokens::ReadSegmentTokens;
use crate::transcripts::stream_store::ActiveMessageStream;
use crate::transcripts::stream_store::{
    active_stream_for_session, find_active_stream_for_run, find_active_stream_for_session,
    read_active_stream,
};
use cairn_db::error::CairnError;
use cairn_db::storage::events::history::{
    sort_chat_order, BodyProjection, EventFilter, HistoryError, HistoryReader,
};
use cairn_db::storage::message_replacements::{
    derived_item_id, effects_notice_event, effects_notice_id, installed_history,
    installed_revision, positioned_layout, retained_carrier_items, HistoryReplacement,
    JournalPosition, JournalRejected, SuffixPlacement,
};
use cairn_db::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::{params, Row, Value};
use cairn_domain::{CodexRetryTerminal, Event, Prompt, Run, RunStatus, TurnEndReason};
use cairn_models::continuation::tool_call_summary;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LastEventDigest {
    #[serde(rename = "type")]
    kind: String,
    content: String,
    tool_name: Option<String>,
    is_pending: bool,
}

pub async fn list_runs_for_job_async(db: &LocalDb, job_id: &str) -> Result<Vec<Run>, CairnError> {
    load_runs_by_sql(
        db,
        format!(
            "SELECT {RUN_COLUMNS} FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, rowid DESC"
        ),
        job_id.to_string(),
    )
    .await
}

/// Page size for [`TranscriptWindow::Tail`] and [`TranscriptWindow::Before`]
/// when the caller does not name one.
pub const TRANSCRIPT_PAGE_LIMIT: usize = 500;

/// The largest page a caller may ask for. A page is one reconstruct-and-project
/// pass over its events, so the bound keeps a single request from becoming the
/// whole-lineage load windowing exists to avoid.
const TRANSCRIPT_PAGE_LIMIT_MAX: usize = 2_000;

/// Where an event sits in its job's transcript.
///
/// `run_seq` is the 1-based position of the event's run among the job's runs,
/// ordered by creation: the same numbering a `chat/{runSeq}/{eventSeq}` URI
/// resolves, so a row's address and its position never disagree. `sequence` is
/// the per-run ordinal, unique within a run (`idx_events_run_sequence`) and
/// reserved when a message starts streaming, so a streamed message keeps its
/// place even though its row is inserted at finalize.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TranscriptPosition {
    pub run_seq: i64,
    pub sequence: i64,
}

/// Which slice of a job's transcript a read asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum TranscriptWindow {
    /// The newest `limit` events, plus the forward cursor and a backward one.
    Tail { limit: usize },
    /// The `limit` events immediately older than `position`.
    Before {
        position: TranscriptPosition,
        limit: usize,
    },
    /// Every event inserted after the forward cursor `rowid`, in insertion order.
    After { rowid: i64 },
}

/// One window of a job's transcript.
///
/// `Tail` and `Before` pages are contiguous runs of the transcript in position
/// order, oldest first; stitched newest-to-oldest they reproduce
/// [`list_events_for_session`]'s order exactly. `After` returns what was
/// inserted since the cursor in insertion order, which can differ from position
/// order (a streamed message is inserted at finalize but positioned at its
/// start), so the caller places each delta event by its position.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JobTranscriptWindow {
    /// Bodies the transcript list never renders are withheld; see
    /// [`withhold_unrendered_body`].
    pub events: Vec<Event>,
    /// The run ordinal of every run present in `events` or `streaming`.
    pub run_ordinals: std::collections::HashMap<String, i64>,
    /// Forward cursor: the newest event rowid across the lineage, read before
    /// the page so anything inserted after it arrives through `After`. Echoes
    /// the cursor on an empty `After`; `None` on a `Before` page, which does not
    /// move the forward cursor.
    pub last_rowid: Option<i64>,
    /// Backward cursor: the position of the oldest event returned, to pass to
    /// the next `Before`. `None` once the head of the transcript is reached, and
    /// always `None` on `After`.
    pub older: Option<TranscriptPosition>,
    /// The active-stream placeholder, kept out of `events`. Only `Tail` and
    /// `After` read it; an older page leaves the caller's placeholder alone.
    pub streaming: Option<Event>,
    /// The job's active-history revision this window was projected at. A
    /// replaced message rewrites history rather than appending to it, so events
    /// and cursors from different revisions never compose: the caller re-tails.
    pub history_revision: i64,
    /// Where a row sits when that differs from its physical address: a
    /// corrected message (stored in its replacement run) and the retained items
    /// of a split carrier are shown at the original message's slot. Every other
    /// row's position is `(runOrdinals[runId], sequence, item 0)`.
    pub logical_positions: std::collections::HashMap<String, LogicalPosition>,
    /// Set when the job's replacement journal cannot be applied to its rows.
    /// The window then shows physical history, every message as originally
    /// sent, and this line tells the reader so. Context assembly still refuses
    /// such a journal; only display degrades.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub history_notice: Option<String>,
}

/// What the transcript says when it shows physical history in place of a
/// journal it could not apply.
pub const HISTORY_FALLBACK_NOTICE: &str = "An edit to a message in this thread could not be applied, so this view shows every message as it was originally sent.";

/// A row's place in the active transcript: a physical slot, then `item` among
/// the rows that slot hosts. Pages never split a slot's rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LogicalPosition {
    pub run_seq: i64,
    pub sequence: i64,
    pub item: i64,
}

/// Windowed transcript loader for application views, keyed by the NODE.
///
/// A displayed transcript's identity is the job, never the session instance
/// under it. Sessions are mortal: a cold-resume reseed, a prompt edit, or a
/// cross-provider model change rotates the job onto a fresh successor session
/// (`sessions::queries::rotate_session`). A caller that named a session id
/// would be holding a dead key from that moment on, and — because the delta is
/// a cursor walk that simply returns nothing for a session no longer being
/// written to — would go silently blind rather than fail (CAIRN-3262). So the
/// session is resolved here, per read, from the job itself.
///
/// Resolving from the job also makes cross-job leakage structural instead of
/// validated: the session comes from the requested job's own row, so no client
/// pointer can address another job's transcript at all.
///
/// Every window is ACTIVE history: the replacement journal is resolved first
/// and applied to whatever the page reads, since a cut or a correction is
/// usually outside the page it shapes. A read an installation raced is retried
/// rather than returned with a revision its events do not match.
///
/// Every step is one pooled statement on the caller's runtime, so the read
/// bound can cut any one of them and a stall names the statement it stalled on.
pub async fn list_job_transcript_window(
    db: &LocalDb,
    job_id: &str,
    window: TranscriptWindow,
) -> Result<JobTranscriptWindow, CairnError> {
    for _ in 0..ACTIVE_HISTORY_READ_ATTEMPTS {
        let read = read_job_transcript_window(db, job_id, window).await?;
        if installed_revision(db, job_id)
            .await
            .map_err(CairnError::from)?
            == read.history_revision
        {
            return Ok(read);
        }
    }
    Err(CairnError::from(DbError::Row(
        "active history changed while it was being read; retry".into(),
    )))
}

const ACTIVE_HISTORY_READ_ATTEMPTS: usize = 3;

async fn read_job_transcript_window(
    db: &LocalDb,
    job_id: &str,
    window: TranscriptWindow,
) -> Result<JobTranscriptWindow, CairnError> {
    let echoed_cursor = match window {
        TranscriptWindow::After { rowid } => Some(rowid),
        _ => None,
    };
    let job_runs = load_job_run_ordinals(db, job_id).await?;
    let mut reader = HistoryReader::new(db);
    let (history, history_notice) =
        match resolve_active_history(db, &mut reader, job_id, &job_runs).await? {
            Ok(history) => (history, None),
            Err(rejected) => (
                physical_history(db, job_id, &rejected).await?,
                Some(HISTORY_FALLBACK_NOTICE.to_string()),
            ),
        };
    let Some(session_id) = resolve_job_transcript_session(db, job_id.to_string()).await? else {
        // A node that has never opened a session has an empty transcript, not an
        // error; echo the cursor so the caller holds position.
        return Ok(JobTranscriptWindow {
            events: Vec::new(),
            run_ordinals: std::collections::HashMap::new(),
            last_rowid: echoed_cursor,
            older: None,
            streaming: None,
            history_revision: history.revision,
            logical_positions: std::collections::HashMap::new(),
            history_notice,
        });
    };

    let (page, last_rowid, older, read_stream) = match window {
        TranscriptWindow::Tail { limit } => {
            let lineage = load_session_lineage_ids(db, &session_id).await?;
            let runs = lineage_runs(&job_runs, &lineage);
            prime_transcript_sources(&mut reader, &lineage, &runs).await?;
            let last_rowid = max_event_rowid_for_lineage(&mut reader, &lineage).await?;
            let (page, older) =
                load_transcript_page(&mut reader, &runs, None, limit, &history).await?;
            (page, last_rowid, older, true)
        }
        TranscriptWindow::Before { position, limit } => {
            let lineage = load_session_lineage_ids(db, &session_id).await?;
            let runs = lineage_runs(&job_runs, &lineage);
            prime_transcript_sources(&mut reader, &lineage, &runs).await?;
            let (page, older) =
                load_transcript_page(&mut reader, &runs, Some(position), limit, &history).await?;
            (page, None, older, false)
        }
        TranscriptWindow::After { rowid } => {
            let sessions = [session_id.clone()];
            let runs = lineage_runs(&job_runs, &sessions);
            prime_transcript_sources(&mut reader, &sessions, &runs).await?;
            let (events, last_rowid) =
                load_session_events_after(&mut reader, &session_id, rowid).await?;
            (history.project_delta(events), last_rowid, None, true)
        }
    };

    let mut logical_positions = std::collections::HashMap::new();
    let mut events = Vec::with_capacity(page.len());
    for (position, event) in page {
        if let Some(position) = position {
            logical_positions.insert(event.id.clone(), position);
        }
        events.push(event);
    }
    apply_lean_read_projection(db, &mut reader, &mut events).await?;
    let streaming = if read_stream {
        active_stream_event_for_session(db, &session_id).await?
    } else {
        None
    };

    let ordinal_of: std::collections::HashMap<&str, i64> = job_runs
        .iter()
        .map(|run| (run.id.as_str(), run.ordinal))
        .collect();
    let run_ordinals = events
        .iter()
        .chain(streaming.iter())
        .filter_map(|event| {
            ordinal_of
                .get(event.run_id.as_str())
                .map(|ordinal| (event.run_id.clone(), *ordinal))
        })
        .collect();

    Ok(JobTranscriptWindow {
        events,
        run_ordinals,
        last_rowid,
        older,
        streaming,
        history_revision: history.revision,
        logical_positions,
        history_notice,
    })
}

/// Physical history at the job's installed revision, for a display reader whose
/// journal was refused. The revision is the installed one, so the read-retry
/// check and the caller's revision comparisons agree with every other read.
async fn physical_history(
    db: &LocalDb,
    job_id: &str,
    rejected: &JournalRejected,
) -> Result<ActiveWindowHistory, CairnError> {
    log::warn!(
        "job {job_id} transcript shows physical history: replacement journal refused: {rejected}"
    );
    let revision = installed_revision(db, job_id)
        .await
        .map_err(CairnError::from)?;
    Ok(ActiveWindowHistory::physical(revision))
}

/// Where `event_id` sits in this job's active transcript, in the coordinates a
/// [`TranscriptWindow::Before`] takes: `None` when the job's active transcript
/// does not hold it (another job's event, or one a replacement abandoned), so
/// no amount of paging can reach it. A corrected message or a retained carrier
/// item answers with the slot it is shown at. For a caller holding an event id
/// with no event, such as a link to one.
pub async fn locate_job_event(
    db: &LocalDb,
    job_id: &str,
    event_id: &str,
) -> Result<Option<TranscriptPosition>, CairnError> {
    let job_runs = load_job_run_ordinals(db, job_id).await?;
    let mut reader = HistoryReader::new(db);
    let history = match resolve_active_history(db, &mut reader, job_id, &job_runs).await? {
        Ok(history) => history,
        Err(rejected) => physical_history(db, job_id, &rejected).await?,
    };
    if let Some(slot) = history.slot_showing(event_id) {
        return Ok(Some(slot.position));
    }
    let run_ids: Vec<String> = job_runs.iter().map(|run| run.id.clone()).collect();
    let located = reader
        .locate_event(&run_ids, event_id)
        .await
        .map_err(history_error)?;
    Ok(located.and_then(|location| {
        if history.hides_at(event_id, &location.run_id, location.sequence) {
            return None;
        }
        job_runs
            .iter()
            .find(|run| run.id == location.run_id)
            .map(|run| TranscriptPosition {
                run_seq: run.ordinal,
                sequence: location.sequence,
            })
    }))
}

/// The replacement journal resolved against the job's physical rows, for a
/// windowed reader. Applying it to any page yields that page of
/// `message_replacements::project_events` over the whole history: the same
/// hidden suffix (including late rows of an abandoned run), and each corrected
/// message at its original slot. It never hides anything silently: a journal
/// naming a correction, cut or abandoned row the job does not hold, or a suffix
/// that does not follow its cut, is refused, and the window reader then shows
/// [`ActiveWindowHistory::physical`] history with a notice instead.
#[derive(Default)]
struct ActiveWindowHistory {
    revision: i64,
    relocated: HashSet<String>,
    suffix: SuffixPlacement,
    run_sequences: HashMap<String, i64>,
    slots: Vec<PlacedSlot>,
}

/// A [`LogicalSlot`] at its physical position.
struct PlacedSlot {
    position: TranscriptPosition,
    slot_run_id: String,
    slot_event_id: String,
    retained_items: i64,
    /// Effects notices of every edit installed into this slot, in order, each
    /// with the `(event id, run id)` of that edit's own correction, which
    /// `effects_notice_event` takes its address and provenance from.
    notices: Vec<PlacedNotice>,
    /// `(event id, run id)` of the correction shown here.
    corrected: Option<(String, String)>,
}

struct PlacedNotice {
    operation_id: String,
    text: String,
    corrected: (String, String),
}

impl ActiveWindowHistory {
    /// Every physical row as stored: nothing hidden and no slot relocated.
    fn physical(revision: i64) -> Self {
        Self {
            revision,
            ..Self::default()
        }
    }

    fn hides_at(&self, event_id: &str, run_id: &str, sequence: i64) -> bool {
        self.relocated.contains(event_id)
            || self.run_sequences.get(run_id).is_some_and(|&run_seq| {
                self.suffix
                    .hides(event_id, JournalPosition { run_seq, sequence })
            })
    }

    fn hides(&self, event: &Event) -> bool {
        self.hides_at(&event.id, &event.run_id, i64::from(event.sequence))
    }

    fn correction_slot(&self, event_id: &str) -> Option<&PlacedSlot> {
        self.slots.iter().find(|slot| {
            slot.corrected
                .as_ref()
                .is_some_and(|(corrected, _)| corrected == event_id)
        })
    }

    /// The slot showing `event_id`, as its correction, a retained item, or an
    /// effects notice.
    fn slot_showing(&self, event_id: &str) -> Option<&PlacedSlot> {
        self.correction_slot(event_id).or_else(|| {
            self.slots.iter().find(|slot| {
                (0..usize::try_from(slot.retained_items).unwrap_or(0))
                    .any(|ordinal| derived_item_id(&slot.slot_event_id, ordinal) == event_id)
                    || slot
                        .notices
                        .iter()
                        .any(|notice| effects_notice_id(&notice.operation_id) == event_id)
            })
        })
    }

    /// A forward delta in active terms: abandoned rows dropped, and a
    /// correction placed at its slot rather than at the tail it was stored in.
    fn project_delta(&self, events: Vec<Event>) -> Vec<(Option<LogicalPosition>, Event)> {
        events
            .into_iter()
            .filter_map(|event| {
                if !self.hides(&event) {
                    return Some((None, event));
                }
                self.correction_slot(&event.id)
                    .map(|slot| (Some(slot.logical(slot.correction_item())), event))
            })
            .collect()
    }
}

impl PlacedSlot {
    fn logical(&self, item: i64) -> LogicalPosition {
        LogicalPosition {
            run_seq: self.position.run_seq,
            sequence: self.position.sequence,
            item,
        }
    }

    /// Items `0..retained_items` are kept carrier items, then one per effects
    /// notice, then the correction: the order `project_events` emits.
    fn correction_item(&self) -> i64 {
        self.retained_items + self.notices.len() as i64
    }

    /// The rows this slot shows, in item order.
    async fn rows(
        &self,
        reader: &mut HistoryReader<'_>,
    ) -> Result<Vec<(LogicalPosition, Event)>, CairnError> {
        let mut rows = Vec::new();
        if self.retained_items > 0 {
            let carrier = fetch_event(reader, &self.slot_run_id, &self.slot_event_id).await?;
            for (ordinal, item) in retained_carrier_items(&carrier, self.retained_items)
                .map_err(CairnError::from)?
                .into_iter()
                .enumerate()
            {
                rows.push((self.logical(ordinal as i64), item));
            }
        }
        for (index, notice) in self.notices.iter().enumerate() {
            let (event_id, run_id) = &notice.corrected;
            let corrected = fetch_event(reader, run_id, event_id).await?;
            rows.push((
                self.logical(self.retained_items + index as i64),
                effects_notice_event(&corrected, &notice.operation_id, &notice.text),
            ));
        }
        if let Some((event_id, run_id)) = &self.corrected {
            rows.push((
                self.logical(self.correction_item()),
                fetch_event(reader, run_id, event_id).await?,
            ));
        }
        Ok(rows)
    }
}

async fn fetch_event(
    reader: &mut HistoryReader<'_>,
    run_id: &str,
    event_id: &str,
) -> Result<Event, CairnError> {
    reader
        .run_events_by_id(run_id, &[event_id.to_string()])
        .await
        .map_err(history_error)?
        .into_iter()
        .next()
        .map(|row| row.event)
        .ok_or_else(|| {
            CairnError::from(DbError::Row(
                "replacement history names an event its run does not hold".into(),
            ))
        })
}

/// The job's journal resolved for a windowed reader. A journal the job's rows
/// refute is `Ok(Err(_))`, for the caller to fall back on; a failed read stays
/// an error, so a transient fault never silently shows unedited history.
async fn resolve_active_history(
    db: &LocalDb,
    reader: &mut HistoryReader<'_>,
    job_id: &str,
    job_runs: &[JobRun],
) -> Result<Result<ActiveWindowHistory, JournalRejected>, CairnError> {
    let replacements = installed_history(db, job_id)
        .await
        .map_err(CairnError::from)?;
    if replacements.is_empty() {
        return Ok(Ok(ActiveWindowHistory::default()));
    }
    let wanted: HashSet<String> = replacements
        .iter()
        .flat_map(|change| {
            change
                .abandoned_event_ids
                .iter()
                .chain([
                    &change.cut_event_id,
                    &change.context_event_id,
                    &change.replacement_event_id,
                ])
                .cloned()
        })
        .collect();
    let located = locate_job_events(db, reader, job_runs, wanted).await?;
    Ok(place_journal(&replacements, &located, job_runs))
}

/// Resolve the shared journal layout to indexed transcript slots.
fn place_journal(
    replacements: &[HistoryReplacement],
    located: &std::collections::HashMap<String, (String, i64)>,
    job_runs: &[JobRun],
) -> Result<ActiveWindowHistory, JournalRejected> {
    let run_sequences: HashMap<_, _> = job_runs
        .iter()
        .map(|run| (run.id.clone(), run.ordinal))
        .collect();
    let physical = |id: &str| {
        let (run, sequence) = located.get(id)?;
        Some(JournalPosition {
            run_seq: *run_sequences.get(run)?,
            sequence: *sequence,
        })
    };
    let (layout, suffix) = positioned_layout(replacements, physical)?;
    let place = |operation_id: Option<&str>,
                 event_id: &str|
     -> Result<(String, TranscriptPosition), JournalRejected> {
        let absent = || {
            JournalRejected::new(
                operation_id,
                format!("replacement history names {event_id}, which this job does not hold"),
            )
        };
        let (run_id, sequence) = located.get(event_id).ok_or_else(absent)?;
        let ordinal = *run_sequences.get(run_id).ok_or_else(absent)?;
        Ok((
            run_id.clone(),
            TranscriptPosition {
                run_seq: ordinal,
                sequence: *sequence,
            },
        ))
    };

    let correction_of: std::collections::HashMap<&str, &str> = replacements
        .iter()
        .map(|change| {
            (
                change.operation_id.as_str(),
                change.replacement_event_id.as_str(),
            )
        })
        .collect();
    let mut slots = Vec::with_capacity(layout.slots.len());
    for slot in &layout.slots {
        let (slot_run_id, position) = place(None, &slot.slot_event_id)?;
        let corrected = match &slot.corrected_event_id {
            Some(event_id) => {
                let (run_id, _) = place(None, event_id)?;
                Some((event_id.clone(), run_id))
            }
            None => None,
        };
        let mut notices = Vec::with_capacity(slot.effects_notices.len());
        for (operation_id, text) in &slot.effects_notices {
            let event_id = correction_of.get(operation_id.as_str()).ok_or_else(|| {
                JournalRejected::new(
                    Some(operation_id),
                    "an effects notice names no installed correction",
                )
            })?;
            let (run_id, _) = place(Some(operation_id), event_id)?;
            notices.push(PlacedNotice {
                operation_id: operation_id.clone(),
                text: text.clone(),
                corrected: (event_id.to_string(), run_id),
            });
        }
        slots.push(PlacedSlot {
            position,
            slot_run_id,
            slot_event_id: slot.slot_event_id.clone(),
            retained_items: slot.retained_items,
            notices,
            corrected,
        });
    }
    Ok(ActiveWindowHistory {
        revision: layout.revision,
        relocated: layout.relocated,
        suffix,
        run_sequences,
        slots,
    })
}

/// `(run id, sequence)` of each event in `wanted` that one of the job's runs
/// holds. Hot rows answer in bulk by primary key; an id that is not hot is
/// looked for in the job's archived runs.
async fn locate_job_events(
    db: &LocalDb,
    reader: &mut HistoryReader<'_>,
    job_runs: &[JobRun],
    wanted: HashSet<String>,
) -> Result<std::collections::HashMap<String, (String, i64)>, CairnError> {
    let job_run_ids: HashSet<&str> = job_runs.iter().map(|run| run.id.as_str()).collect();
    let wanted: Vec<String> = wanted.into_iter().collect();
    let mut located = std::collections::HashMap::new();
    for chunk in wanted.chunks(256) {
        let (placeholders, binds) = text_in_list(chunk);
        let rows = db
            .query_all(
                format!("SELECT id, run_id, sequence FROM events WHERE id IN ({placeholders})"),
                binds,
                |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
            )
            .await
            .map_err(CairnError::from)?;
        for (id, run_id, sequence) in rows {
            if job_run_ids.contains(run_id.as_str()) {
                located.insert(id, (run_id, sequence));
            }
        }
    }
    let run_ids: Vec<String> = job_runs.iter().map(|run| run.id.clone()).collect();
    for event_id in wanted {
        if located.contains_key(&event_id) {
            continue;
        }
        if let Some(location) = reader
            .locate_event(&run_ids, &event_id)
            .await
            .map_err(history_error)?
        {
            located.insert(event_id, (location.run_id, location.sequence));
        }
    }
    Ok(located)
}

fn history_error(error: HistoryError) -> CairnError {
    CairnError::from(DbError::from(error))
}

/// The session's in-flight message as a transcript placeholder event.
pub async fn active_stream_event_for_session(
    db: &LocalDb,
    session_id: &str,
) -> Result<Option<Event>, CairnError> {
    Ok(active_stream_for_session(db, session_id)
        .await
        .map_err(CairnError::from)?
        .map(active_stream_to_event))
}

/// One of a job's runs, with the ordinal its chat addresses carry.
struct JobRun {
    id: String,
    session_id: Option<String>,
    ordinal: i64,
}

/// Every run of the job by its stored `run_seq`, the key
/// `address_lookup::RUN_BY_SEQ` resolves `chat/{runSeq}/...` URIs through, so
/// an emitted coordinate and its resolution read one number.
const JOB_RUN_ORDINALS_SQL: &str = "SELECT id, session_id, run_seq
     FROM runs
     WHERE job_id = ?1 AND run_seq IS NOT NULL
     ORDER BY run_seq ASC";

async fn load_job_run_ordinals(db: &LocalDb, job_id: &str) -> Result<Vec<JobRun>, CairnError> {
    db.query_all(JOB_RUN_ORDINALS_SQL, params![job_id], |row| {
        Ok(JobRun {
            id: row.text(0)?,
            session_id: row.opt_text(1)?,
            ordinal: row.i64(2)?,
        })
    })
    .await
    .map_err(CairnError::from)
}

/// The job's runs that belong to the transcript's rotation lineage, oldest
/// first, as `(run_id, ordinal)`. A run of a session outside the lineage (a
/// session the job started fresh rather than rotated into) keeps its ordinal —
/// URIs count it — but contributes no events.
fn lineage_runs<'a>(job_runs: &'a [JobRun], lineage: &[String]) -> Vec<(&'a str, i64)> {
    let lineage: HashSet<&str> = lineage.iter().map(String::as_str).collect();
    job_runs
        .iter()
        .filter(|run| {
            run.session_id
                .as_deref()
                .is_some_and(|session| lineage.contains(session))
        })
        .map(|run| (run.id.as_str(), run.ordinal))
        .collect()
}

async fn prime_transcript_sources(
    reader: &mut HistoryReader<'_>,
    sessions: &[String],
    runs: &[(&str, i64)],
) -> Result<(), CairnError> {
    let run_ids: Vec<String> = runs.iter().map(|(id, _)| (*id).to_string()).collect();
    reader
        .prime_sessions_and_runs(sessions, &run_ids)
        .await
        .map_err(history_error)
}

/// One backward page of the active transcript, oldest first, each row with its
/// logical position when that differs from its physical one, and the backward
/// cursor for the page after it.
///
/// Walks the lineage's runs newest to oldest and pages each one on
/// `idx_events_run_sequence` (`run_id = ? AND sequence < ? ORDER BY sequence
/// DESC LIMIT ?`), so a page costs what it returns rather than what precedes
/// it. Runs are long (hundreds of events), so a page usually cuts inside one.
/// Rows the active history hides do not count toward `limit`; the walk reads on
/// past them.
///
/// The page then snaps back to the start of the turn its oldest event belongs
/// to, up to twice `limit`, so a page boundary does not split a tool call from
/// its result or break up a lifecycle group. Last, every slot the page's span
/// covers receives the rows shown there, whatever page they are stored on.
async fn load_transcript_page(
    reader: &mut HistoryReader<'_>,
    runs: &[(&str, i64)],
    before: Option<TranscriptPosition>,
    limit: usize,
    history: &ActiveWindowHistory,
) -> Result<
    (
        Vec<(Option<LogicalPosition>, Event)>,
        Option<TranscriptPosition>,
    ),
    CairnError,
> {
    let limit = limit.clamp(1, TRANSCRIPT_PAGE_LIMIT_MAX);
    let mut walk = PageWalk::default();
    'runs: for (run_id, ordinal) in runs.iter().rev() {
        let mut below = match before {
            Some(position) if *ordinal > position.run_seq => continue,
            Some(position) if *ordinal == position.run_seq => position.sequence,
            _ => i64::MAX,
        };
        loop {
            let want = limit - walk.visible.len();
            let rows = load_run_events_before(reader, run_id, below, None, want).await?;
            let exhausted = rows.len() < want;
            for event in rows {
                below = i64::from(event.sequence);
                walk.take(*ordinal, run_id, event, history);
            }
            if walk.visible.len() >= limit {
                walk.reached_head = false;
                break 'runs;
            }
            if exhausted {
                break;
            }
        }
    }

    if !walk.reached_head {
        snap_page_to_turn_start(reader, &mut walk, limit * 2, history).await?;
    }

    let older = if walk.reached_head {
        None
    } else {
        walk.oldest.as_ref().map(|oldest| oldest.position)
    };
    let mut page: Vec<(LogicalPosition, bool, Event)> = walk
        .visible
        .into_iter()
        .rev()
        .map(|(position, event)| {
            let logical = LogicalPosition {
                run_seq: position.run_seq,
                sequence: position.sequence,
                item: 0,
            };
            (logical, false, event)
        })
        .collect();
    // The page spans `[older, before)`: a slot at `older` belongs to this page,
    // because the next one reads strictly below it.
    let lineage: HashSet<i64> = runs.iter().map(|(_, ordinal)| *ordinal).collect();
    for slot in &history.slots {
        let covered = lineage.contains(&slot.position.run_seq)
            && older.is_none_or(|floor| slot.position >= floor)
            && before.is_none_or(|ceiling| slot.position < ceiling);
        if covered {
            for (logical, event) in slot.rows(reader).await? {
                page.push((logical, true, event));
            }
        }
    }
    page.sort_by_key(|(logical, _, _)| *logical);
    Ok((
        page.into_iter()
            .map(|(logical, relocated, event)| (relocated.then_some(logical), event))
            .collect(),
        older,
    ))
}

/// The oldest row a backward walk read, shown or hidden: the cursor and the
/// turn snap both continue from where reading stopped, not from the oldest
/// visible row.
struct WalkedRow {
    position: TranscriptPosition,
    run_id: String,
    turn_id: Option<String>,
}

struct PageWalk {
    /// Newest first.
    visible: Vec<(TranscriptPosition, Event)>,
    oldest: Option<WalkedRow>,
    reached_head: bool,
}

impl Default for PageWalk {
    fn default() -> Self {
        PageWalk {
            visible: Vec::new(),
            oldest: None,
            reached_head: true,
        }
    }
}

impl PageWalk {
    fn take(&mut self, ordinal: i64, run_id: &str, event: Event, history: &ActiveWindowHistory) {
        let position = TranscriptPosition {
            run_seq: ordinal,
            sequence: i64::from(event.sequence),
        };
        self.oldest = Some(WalkedRow {
            position,
            run_id: run_id.to_string(),
            turn_id: event.turn_id.clone(),
        });
        if !history.hides(&event) {
            self.visible.push((position, event));
        }
    }
}

/// A run's events with `floor <= sequence < below`, newest first, reconstructed
/// with their unrendered bodies withheld.
async fn load_run_events_before(
    reader: &mut HistoryReader<'_>,
    run_id: &str,
    below: i64,
    floor: Option<i64>,
    limit: usize,
) -> Result<Vec<Event>, CairnError> {
    let page = reader
        .run_events_window(
            run_id,
            below,
            floor.unwrap_or(i64::MIN),
            limit,
            EventFilter::projecting(list_bodies()),
        )
        .await
        .map_err(history_error)?;
    Ok(page.into_events())
}

/// Extend a walk back to the first event of the turn its oldest row belongs
/// to, without growing the visible page past `cap` events.
async fn snap_page_to_turn_start(
    reader: &mut HistoryReader<'_>,
    walk: &mut PageWalk,
    cap: usize,
    history: &ActiveWindowHistory,
) -> Result<(), CairnError> {
    let Some(oldest) = walk.oldest.as_ref() else {
        return Ok(());
    };
    let Some(turn_id) = oldest.turn_id.clone() else {
        return Ok(());
    };
    let room = cap.saturating_sub(walk.visible.len());
    if room == 0 {
        return Ok(());
    }
    let ordinal = oldest.position.run_seq;
    let oldest_sequence = oldest.position.sequence;
    let run_id = oldest.run_id.clone();
    let turn_start = reader
        .turn_start_sequence(&turn_id, &run_id)
        .await
        .map_err(history_error)?;
    let Some(turn_start) = turn_start.filter(|start| *start < oldest_sequence) else {
        return Ok(());
    };
    let rows =
        load_run_events_before(reader, &run_id, oldest_sequence, Some(turn_start), room).await?;
    for event in rows {
        walk.take(ordinal, &run_id, event, history);
    }
    Ok(())
}

/// The session whose rotation lineage is this job's transcript.
///
/// `jobs.current_session_id` is the live head. Before a job's first turn stamps
/// it, the newest run already carries the session its events are written under,
/// so that is the same transcript by another name — one resolution covers both
/// windows and there is no second client-side fallback path to keep in step.
async fn resolve_job_transcript_session(
    db: &LocalDb,
    job_id: String,
) -> Result<Option<String>, CairnError> {
    let current = db
        .query_opt(
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            params![job_id.as_str()],
            |row| row.opt_text(0),
        )
        .await
        .map_err(CairnError::from)?
        .flatten();
    if current.is_some() {
        return Ok(current);
    }

    db.query_opt(
        "SELECT session_id
         FROM runs
         WHERE job_id = ?1 AND session_id IS NOT NULL
         ORDER BY created_at DESC, rowid DESC
         LIMIT 1",
        params![job_id.as_str()],
        |row| row.opt_text(0),
    )
    .await
    .map_err(CairnError::from)
    .map(Option::flatten)
}

fn active_stream_to_event(active: ActiveMessageStream) -> Event {
    Event {
        id: active.stream.id.clone(),
        run_id: active.stream.run_id.clone(),
        session_id: active.stream.session_id.clone(),
        sequence: active.stream.sequence,
        timestamp: active.stream.created_at as i64,
        event_type: "assistant:streaming".to_string(),
        data: active.to_streaming_event_json(),
        parent_tool_use_id: None,
        created_at: active.stream.created_at as i64,
        input_tokens: None,
        cache_read_tokens: None,
        cache_create_tokens: None,
        output_tokens: None,
        turn_id: active.stream.turn_id.clone(),
        thinking_tokens: None,
        cost_usd: None,
        storage_mode: None,
        content_commit: None,
        content_change_id: None,
        content_render_sha: None,
        data_blob: None,
        codec: None,
        read_segments: None,
    }
}

fn insert_active_stream_for_session(
    events: &mut Vec<Event>,
    active: ActiveMessageStream,
    run_position: &std::collections::HashMap<String, usize>,
) {
    let active_event = active_stream_to_event(active);
    let active_position = run_position
        .get(&active_event.run_id)
        .copied()
        .unwrap_or(usize::MAX);
    let insert_at = events
        .iter()
        .rposition(|event| {
            let event_position = run_position
                .get(&event.run_id)
                .copied()
                .unwrap_or(usize::MAX);
            event_position < active_position
                || (event_position == active_position
                    && event.created_at <= active_event.created_at)
        })
        .map(|idx| idx + 1)
        .unwrap_or(0);
    events.insert(insert_at, active_event);
}

fn insert_active_stream_by_created_at(events: &mut Vec<Event>, active: ActiveMessageStream) {
    let active_event = active_stream_to_event(active);
    let insert_at = events
        .iter()
        .rposition(|event| event.created_at <= active_event.created_at)
        .map(|idx| idx + 1)
        .unwrap_or(0);
    events.insert(insert_at, active_event);
}

/// Canonical column projection for the `runs` table, in the exact order
/// [`run_from_row`] reads them. This is the single source of truth for the runs
/// projection: every `SELECT ... FROM runs` that maps to a [`Run`] builds its
/// column list from here, so a `runs`-column change (such as migration 0081
/// dropping `backend`) cannot silently drift across duplicate copies.
pub const RUN_COLUMNS: &str = "id, issue_id, project_id, job_id, status, session_id, error_message,
    started_at, exited_at, created_at, updated_at, chat_id, exit_reason, start_mode";

// The event-column contract lives in `storage` so the read path (the storage
// search index) can reach it without an upward edge. Re-exported here so this
// module's own SQL and every existing `crate::runs::queries::EVENT_COLUMNS` /
// `event_from_row` consumer (analytics, archival, transcript) keeps compiling
// unchanged.
pub use cairn_db::storage::events::columns::{event_from_row, EVENT_COLUMNS, EVENT_COLUMN_COUNT};

const PROMPT_COLUMNS: &str = "id, run_id, questions, response, created_at, answered_at, turn_id, resolution_id, resolution_surface, resolution_provider, resolution_conversation, resolution_actor, tool_use_id";

/// Exit reason for a stale run whose surviving process this sweep stopped. Kept
/// distinct from the blanket `crash` so a row says whether the death was caused
/// or assumed.
pub const ORPHAN_REAPED_EXIT_REASON: &str = "orphan_reaped";

/// Which question [`settle_stale_run`] is answering, which decides what it
/// writes on the turns the run stranded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StaleRunSettlement {
    /// The startup sweep: the run belonged to a host that is gone. Its turns
    /// are marked `host_restart` so the job is resumed once after boot.
    HostRestart,
    /// The in-session reaper: a run with no process behind it that no launch
    /// claimed. Its turns keep the ordinary crash settlement.
    Reaped,
}

/// What a stale-run settlement or the boot sweep did to one turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SettledTurnOutcome {
    /// A running turn, `interrupted`. `host_restart` when the boot sweep did it.
    Interrupted,
    /// A pending turn of a stale run the boot sweep settled, `cancelled`
    /// `host_restart`.
    Cancelled,
    /// A pending turn of a stale run the in-session reaper settled, `failed`.
    Failed,
    /// A running turn that held a `run` call open, `yielded` for that call's
    /// wait, which resumes it.
    YieldedForHeldCall,
    /// A pending turn no run ever claimed, `cancelled` `orphaned_pending`.
    OrphanedPending,
}

/// One turn a settlement ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SettledTurn {
    pub job_id: Option<String>,
    /// `None` for a turn no run ever claimed.
    pub run_id: Option<String>,
    pub turn_id: String,
    pub outcome: SettledTurnOutcome,
}

#[derive(Default)]
pub struct ReconcileResult {
    stale_run_count: usize,
    turn_count: usize,
    orphaned_pending_count: usize,
    /// Jobs whose cached status may no longer match their facts, to re-derive
    /// once the sweep's writes have landed. Re-derivation is idempotent, so a
    /// job that is genuinely live is simply written Running again.
    pub reproject_job_ids: Vec<String>,
    /// Thread tasks a release that projected every thread-owned job by liveness
    /// alone left cached `idle` after their work ended. The caller settles them
    /// rather than re-deriving them; see the query that selects them.
    pub stranded_thread_task_ids: Vec<String>,
    /// Node jobs a predecessor host claimed and never launched: claimed, but
    /// with no turn and no run. The caller re-derives them, which writes them
    /// back to Pending, and advances their executions so the DAG claims them
    /// again; see the query that selects them.
    pub never_launched_job_ids: Vec<String>,
    /// Every turn this sweep ended, for the work owed per turn once its writes
    /// have landed.
    pub settled_turns: Vec<SettledTurn>,
    /// Stale runs whose surviving process this sweep actually stopped, as
    /// opposed to ones merely assumed dead.
    reaped_count: usize,
}

pub fn list_runs(db: Arc<LocalDb>, issue_id: &str) -> Result<Vec<Run>, CairnError> {
    let issue_id = issue_id.to_string();
    run_query_db(async move {
        load_runs_by_sql(
            &db,
            format!("SELECT {RUN_COLUMNS} FROM runs WHERE issue_id = ?1 ORDER BY created_at DESC"),
            issue_id,
        )
        .await
    })
}

/// The job's runs, newest first. `created_at` has one-second resolution, so
/// `rowid` breaks its ties — the same rule `list_job_transcript_window` and
/// `chat/{runSeq}/...` URIs number runs by, reversed.
pub fn list_runs_for_job(db: Arc<LocalDb>, job_id: &str) -> Result<Vec<Run>, CairnError> {
    let job_id = job_id.to_string();
    run_query_db(async move {
        load_runs_by_sql(
            &db,
            format!(
                "SELECT {RUN_COLUMNS} FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, rowid DESC"
            ),
            job_id,
        )
        .await
    })
}

pub fn get_run(db: Arc<LocalDb>, id: &str) -> Result<Option<Run>, CairnError> {
    let id = id.to_string();
    run_query_db(async move { load_run(&db, id).await })
}

pub fn list_events(db: Arc<LocalDb>, run_id: &str) -> Result<Vec<Event>, CairnError> {
    let run_id = run_id.to_string();
    let query_db = db.clone();
    let query_run_id = run_id.clone();
    let mut events = run_query_db(async move {
        let mut reader = HistoryReader::new(&query_db);
        let mut events = load_events_for_run_with_reader(&mut reader, &query_run_id).await?;
        apply_lean_read_projection(&query_db, &mut reader, &mut events).await?;
        Ok(events)
    })?;

    if let Some(active) = find_active_stream_for_run(db, &run_id).map_err(CairnError::Internal)? {
        events.push(active_stream_to_event(active));
        events.sort_by_key(|event| (event.sequence, event.created_at));
    }
    Ok(events)
}

pub fn list_events_limited(
    db: Arc<LocalDb>,
    run_id: &str,
    limit: i64,
    offset: i64,
) -> Result<Vec<Event>, CairnError> {
    let run_id = run_id.to_string();
    run_query_db(async move { load_events_limited(&db, run_id, limit, offset).await })
}

pub fn list_events_for_session(
    db: Arc<LocalDb>,
    session_id: &str,
) -> Result<Vec<Event>, CairnError> {
    let session_id = session_id.to_string();
    let query_db = db.clone();
    let query_session_id = session_id.clone();
    let (mut events, run_position) =
        run_query_db(async move { load_events_for_session(&query_db, query_session_id).await })?;

    if let Some(active) =
        find_active_stream_for_session(db, &session_id).map_err(CairnError::Internal)?
    {
        insert_active_stream_for_session(&mut events, active, &run_position);
    }

    Ok(events)
}

/// Load full-body durable session events after the caller's cached event count.
///
/// Session events append monotonically in rowid order while a session is active,
/// which is the same invariant the transcript window's `After` delta relies on.
/// Unlike that transcript-facing read, this keeps read result bodies intact so skyline
/// bar widths can be computed without re-reading and re-parsing the whole session.
pub fn list_events_for_session_after_count(
    db: Arc<LocalDb>,
    session_id: &str,
    cached_event_count: i32,
) -> Result<Vec<Event>, CairnError> {
    let session_id = session_id.to_string();
    let offset = i64::from(cached_event_count.max(0));
    run_query_db(async move { load_events_for_session_after_count(&db, session_id, offset).await })
}

/// Where a skyline's processed prefix ends: the last event's run, named by the
/// creation time and rowid that order a lineage's runs, and its sequence, which
/// is unique within the run. The events after it are the rest of that run past
/// `sequence` followed by every later run, so they can be read by seeking
/// rather than by counting past everything before them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkylineEdge {
    pub run_created_at: i64,
    pub run_rowid: i64,
    pub sequence: i64,
}

/// Skyline events read past a position, and the edge after the last of them.
///
/// `edge` is `None` when no event was read, or when the last one belongs to a
/// run outside the lineage: such events sort after every lineage run, by keys
/// no index orders, so no seek can start from them.
#[derive(Debug, Clone)]
pub struct SkylineEvents {
    pub events: Vec<Event>,
    pub edge: Option<SkylineEdge>,
}

/// [`list_events_for_session_after_count`], with the edge after its last event.
pub fn list_skyline_events_after_count(
    db: Arc<LocalDb>,
    session_id: &str,
    cached_event_count: i32,
) -> Result<SkylineEvents, CairnError> {
    let session_id = session_id.to_string();
    let offset = i64::from(cached_event_count.max(0));
    run_query_db(async move {
        let lineage = load_session_lineage_ids(&db, &session_id).await?;
        let events = load_lineage_events_after_count(&db, &lineage, offset).await?;
        let edge = match events.last() {
            Some(last) => edge_after(&db, &lineage, last).await?,
            None => None,
        };
        Ok(SkylineEvents { events, edge })
    })
}

/// The session lineage's events ordered after `edge`, in the order
/// [`list_events_for_session_after_count`] returns them.
///
/// It reads the lineage runs from the edge's run on, then each run's events
/// past the edge's sequence, so its cost is the events after the edge and never
/// the history before it. Events of runs outside the lineage are not read; the
/// caller holds the count of events that arrived and treats a shortfall, which
/// is also what any insert ordered before the edge produces, as a prefix that
/// moved.
pub fn list_skyline_events_after_edge(
    db: Arc<LocalDb>,
    session_id: &str,
    edge: SkylineEdge,
) -> Result<SkylineEvents, CairnError> {
    let session_id = session_id.to_string();
    run_query_db(async move {
        let lineage = load_session_lineage_ids(&db, &session_id).await?;
        load_lineage_events_after_edge(&db, &lineage, edge).await
    })
}

pub fn list_events_for_turn(db: Arc<LocalDb>, turn_id: &str) -> Result<Vec<Event>, CairnError> {
    let turn_id = turn_id.to_string();
    let query_db = db.clone();
    let query_turn_id = turn_id.clone();
    let mut events =
        run_query_db(async move { load_events_for_turn(&query_db, query_turn_id).await })?;
    if let Some(active) = message_streams_for_turn(db, &turn_id)? {
        insert_active_stream_by_created_at(&mut events, active);
    }
    Ok(events)
}

pub fn last_event_for_session(
    db: Arc<LocalDb>,
    session_id: &str,
) -> Result<Option<LastEventDigest>, CairnError> {
    let session_id = session_id.to_string();
    run_query_db(async move { load_last_event_for_session(&db, &session_id).await })
}

pub fn get_pending_prompt(db: Arc<LocalDb>, run_id: &str) -> Result<Option<Prompt>, CairnError> {
    let run_id = run_id.to_string();
    run_query_db(async move { load_pending_prompt(&db, run_id).await })
}

pub fn get_pending_prompt_for_job(
    db: Arc<LocalDb>,
    job_id: &str,
) -> Result<Option<Prompt>, CairnError> {
    let job_id = job_id.to_string();
    run_query_db(async move { load_pending_prompt_for_job(&db, job_id).await })
}

/// Reconcile against an injected process table, so a test can
/// assert which pids were signalled without spawning anything.
pub fn reconcile_stale_runs_with(
    db: Arc<LocalDb>,
    emitter: &dyn cairn_platform::services::emitter::EventEmitter,
    boot_at: i64,
    processes: &dyn crate::agent_process::orphan::ProcessTable,
) {
    let _ = reconcile_stale_runs_inner(
        db,
        emitter,
        boot_at,
        processes,
        &Default::default(),
        &Default::default(),
    );
}

/// Testable startup reconcile with an explicit snapshot of in-flight job launch
/// claims. Production obtains the same snapshot from the orchestrator.
pub fn reconcile_stale_runs_with_claims(
    db: Arc<LocalDb>,
    emitter: &dyn cairn_platform::services::emitter::EventEmitter,
    boot_at: i64,
    processes: &dyn crate::agent_process::orphan::ProcessTable,
    claimed_job_ids: &std::collections::HashSet<String>,
) {
    let _ = reconcile_stale_runs_inner(
        db,
        emitter,
        boot_at,
        processes,
        claimed_job_ids,
        &Default::default(),
    );
}

/// `admitted_run_ids` are runs whose launch is durably queued, leased or
/// starting in ordinary admission. They predate boot but are not stale: startup
/// recovery requeues and relaunches them, so settling them here would crash
/// exactly the launches recovery exists to revive.
pub fn reconcile_stale_runs_inner(
    db: Arc<LocalDb>,
    emitter: &dyn cairn_platform::services::emitter::EventEmitter,
    boot_at: i64,
    processes: &dyn crate::agent_process::orphan::ProcessTable,
    claimed_job_ids: &std::collections::HashSet<String>,
    admitted_run_ids: &std::collections::HashSet<String>,
) -> Result<ReconcileResult, CairnError> {
    let claims = claimed_job_ids.clone();
    let admitted = admitted_run_ids.clone();
    let outcome = run_query_db_scoped(|| {
        reconcile_stale_runs_db(
            db.clone(),
            processes,
            boot_at,
            claims.clone(),
            admitted.clone(),
        )
    });
    match &outcome {
        Ok(result) if result.stale_run_count == 0 && result.orphaned_pending_count == 0 => {}
        Ok(result) => {
            log::info!(
                "Reconciled {} stale runs and {} orphaned pending turns on startup; orphan processes stopped: {}",
                result.stale_run_count,
                result.orphaned_pending_count,
                result.reaped_count
            );
            // Intentionally bare: this startup sweep reconciles many stale runs
            // at once and carries no ids, so the frontend broad-invalidates
            // ["runs"]. (See `crate::notify::run_db_change_ids`.)
            let _ = emitter.emit(
                "db-change",
                serde_json::json!({"table": "runs", "action": "update"}),
            );
            if result.turn_count > 0 || result.orphaned_pending_count > 0 {
                let _ = emitter.emit(
                    "db-change",
                    serde_json::json!({"table": "turns", "action": "update"}),
                );
            }
        }
        Err(err) => {
            log::warn!("Failed to reconcile stale runs on startup: {}", err);
        }
    }
    outcome
}

/// Drive a run query from synchronous code through the one sync-to-async
/// bridge. The query's own `CairnError` rides through the bridge untouched;
/// only the bridge's failures (no runtime, a panic) become `Internal`.
pub fn run_query_db<T, Fut>(future: Fut) -> Result<T, CairnError>
where
    T: Send + 'static,
    Fut: Future<Output = Result<T, CairnError>> + Send + 'static,
{
    run_query_db_scoped(move || future)
}

/// [`run_query_db`] for work that borrows from its caller: the bridge's scoped
/// thread joins before the borrow can end.
fn run_query_db_scoped<T, F, Fut>(build: F) -> Result<T, CairnError>
where
    T: Send,
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = Result<T, CairnError>>,
{
    cairn_db::storage::run_db_blocking(move || async move { Ok(build().await) })
        .map_err(CairnError::Internal)?
}

/// `sql` is built from [`RUN_COLUMNS`] by every caller — it is a `String`, not a
/// `&'static str`, precisely so it can be, which is what keeps the projection
/// single-sourced instead of hand-copied at each list site.
async fn load_runs_by_sql(
    db: &LocalDb,
    sql: String,
    value: String,
) -> Result<Vec<Run>, CairnError> {
    db.query_all(sql, params![value.as_str()], run_from_row)
        .await
        .map_err(CairnError::from)
}

async fn load_run(db: &LocalDb, id: String) -> Result<Option<Run>, CairnError> {
    db.query_opt(
        format!("SELECT {RUN_COLUMNS} FROM runs WHERE id = ?1"),
        params![id.as_str()],
        run_from_row,
    )
    .await
    .map_err(CairnError::from)
}

/// A run's events in sequence order, as a transcript list reads them: every
/// body the list never renders withheld, the rest reconstructed.
async fn load_events_for_run_with_reader(
    reader: &mut HistoryReader<'_>,
    run_id: &str,
) -> Result<Vec<Event>, CairnError> {
    let mut rows = reader
        .run_events(run_id, EventFilter::projecting(list_bodies()))
        .await
        .map_err(history_error)?
        .rows;
    rows.sort_by_key(|row| (row.event.sequence, row.rowid));
    Ok(rows.into_iter().map(|row| row.event).collect())
}

/// A slice of a run's events in sequence order, full bodies reconstructed.
async fn load_events_limited(
    db: &LocalDb,
    run_id: String,
    limit: i64,
    offset: i64,
) -> Result<Vec<Event>, CairnError> {
    Ok(HistoryReader::new(db)
        .run_events_slice(&run_id, limit, offset)
        .await
        .map_err(history_error)?
        .into_events())
}

async fn load_last_event_for_session(
    db: &LocalDb,
    session_id: &str,
) -> Result<Option<LastEventDigest>, CairnError> {
    let events = HistoryReader::new(db)
        .session_tail(session_id, 64)
        .await
        .map_err(history_error)?
        .into_events();

    if events.is_empty() {
        return Ok(None);
    }

    let parsed_events: Vec<StoredTranscriptEvent> = events
        .iter()
        .filter_map(|event| serde_json::from_str::<StoredTranscriptEvent>(&event.data).ok())
        .collect();

    if parsed_events.is_empty() {
        return Ok(None);
    }

    let completed_tool_ids: HashSet<String> = parsed_events
        .iter()
        .filter(|event| event.event_type == "tool_result")
        .filter_map(|event| event.tool_use_id.clone())
        .collect();

    for event in parsed_events.iter().rev() {
        if event.event_type == "assistant" || event.event_type == "assistant:streaming" {
            if let Some(tool_uses) = event.tool_uses.as_ref() {
                for tool in tool_uses.iter().rev() {
                    if !completed_tool_ids.contains(&tool.id) {
                        return Ok(Some(LastEventDigest {
                            kind: "tool".to_string(),
                            content: truncate_digest(
                                tool_call_summary(&tool.name, &tool.input),
                                200,
                            ),
                            tool_name: Some(tool.name.clone()),
                            is_pending: true,
                        }));
                    }
                }
            }

            if let Some(thinking) = event.thinking.as_deref().filter(|value| !value.is_empty()) {
                return Ok(Some(LastEventDigest {
                    kind: "thinking".to_string(),
                    content: truncate_digest(thinking, 200),
                    tool_name: None,
                    is_pending: true,
                }));
            }

            if let Some(content) = event.content.as_deref().filter(|value| !value.is_empty()) {
                return Ok(Some(LastEventDigest {
                    kind: "message".to_string(),
                    content: truncate_digest(content, 200),
                    tool_name: None,
                    is_pending: false,
                }));
            }
        }
    }

    Ok(Some(LastEventDigest {
        kind: "thinking".to_string(),
        content: String::new(),
        tool_name: None,
        is_pending: true,
    }))
}

fn truncate_digest(text: impl AsRef<str>, len: usize) -> String {
    let text = text.as_ref();
    if text.chars().count() <= len {
        return text.to_string();
    }
    text.chars().take(len).collect::<String>() + "…"
}

/// Resolve the in-place rotation lineage of a session: the session ids from the
/// lineage root to `session_id` (oldest → newest), inclusive.
///
/// A session continues its `parent_session_id` *in place* only when that parent
/// was rotated into it — `parent.replaced_by_id == child` and the same `job_id`.
/// That is the exact predicate the resume path uses (see
/// `resolve_prepare_session_start_conn`) to tell a cold-resume reseed / backend /
/// prompt rotation apart from a cross-job fork: a delegated child job also stamps
/// `parent_session_id`, but the parent keeps serving its own job and is never
/// marked `replaced_by` that child. Following only genuine rotation predecessors
/// keeps a child task's transcript from absorbing its parent agent's history,
/// while letting a rotated session's transcript span every predecessor session
/// (CAIRN-2630: a cold-resume reseed must preserve the prior events, not wipe
/// them, since the fresh session it rotates to carries none of the old runs).
async fn load_session_lineage_ids(
    db: &LocalDb,
    session_id: &str,
) -> Result<Vec<String>, CairnError> {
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
                params![current.as_str()],
                |row| row.opt_text(0),
            )
            .await
            .map_err(CairnError::from)?
            .flatten();
        match parent {
            // Cycle guard: a corrupt parent/replaced_by loop must not spin forever.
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

async fn load_events_for_session(
    db: &LocalDb,
    session_id: String,
) -> Result<(Vec<Event>, std::collections::HashMap<String, usize>), CairnError> {
    let lineage = load_session_lineage_ids(db, &session_id).await?;
    load_events_for_lineage(db, &lineage).await
}

/// The newest event rowid anywhere in a rotation lineage.
///
/// The forward cursor must span the whole lineage, not just the session named
/// in the request. A session that was just rotated to has no events of its own
/// yet while its lineage carries the entire prior transcript, so a
/// session-scoped `MAX(rowid)` would hand back a null cursor after returning
/// that history.
///
/// Sessions in a lineage are written strictly one after another, so the newest
/// rowid belongs to the newest session that has any events: the walk runs from
/// the current session backwards and stops at the first one that answers,
/// usually after one seek rather than one per session.
async fn max_event_rowid_for_lineage(
    reader: &mut HistoryReader<'_>,
    lineage: &[String],
) -> Result<Option<i64>, CairnError> {
    for session_id in lineage.iter().rev() {
        let newest = reader
            .session_max_rowid(session_id)
            .await
            .map_err(history_error)?;
        if newest.is_some() {
            return Ok(newest);
        }
    }
    Ok(None)
}

/// `?, ?, ...` and the matching text parameters, for a bound `IN` list.
fn text_in_list(values: &[String]) -> (String, Vec<Value>) {
    let placeholders = vec!["?"; values.len()].join(", ");
    let params = values
        .iter()
        .map(|value| Value::Text(value.clone()))
        .collect();
    (placeholders, params)
}

fn lineage_run_positions_sql(placeholders: &str) -> String {
    format!("SELECT id FROM runs WHERE session_id IN ({placeholders}) ORDER BY created_at ASC, rowid ASC")
}

async fn lineage_run_positions(
    db: &LocalDb,
    lineage: &[String],
) -> Result<std::collections::HashMap<String, usize>, CairnError> {
    let (placeholders, run_params) = text_in_list(lineage);
    let ordered_run_ids: Vec<String> = db
        .query_all(
            lineage_run_positions_sql(&placeholders),
            run_params,
            |row| row.text(0),
        )
        .await
        .map_err(CairnError::from)?;
    Ok(ordered_run_ids
        .into_iter()
        .enumerate()
        .map(|(i, id)| (id, i))
        .collect())
}

async fn load_events_for_lineage(
    db: &LocalDb,
    lineage: &[String],
) -> Result<(Vec<Event>, std::collections::HashMap<String, usize>), CairnError> {
    let run_position = lineage_run_positions(db, lineage).await?;
    let mut reader = HistoryReader::new(db);
    reader
        .prime_sessions_and_runs(lineage, &run_position.keys().cloned().collect::<Vec<_>>())
        .await
        .map_err(history_error)?;
    let mut db_events: Vec<Event> = Vec::new();
    for sid in lineage {
        let page = reader
            .session_events_after(sid, None, i64::MIN, EventFilter::default())
            .await
            .map_err(history_error)?;
        db_events.extend(page.into_events());
    }
    let mut indexed: Vec<(usize, Event)> = db_events.into_iter().enumerate().collect();

    // Within a run, `sequence` is the order: it is unique per run and reserved
    // when a message starts streaming, whereas the row (and its rowid) lands at
    // finalize. `created_at` has one-second resolution, so it cannot break the
    // ties that interleave makes.
    indexed.sort_by(|(idx_a, a), (idx_b, b)| {
        let pos_a = run_position.get(&a.run_id).copied().unwrap_or(usize::MAX);
        let pos_b = run_position.get(&b.run_id).copied().unwrap_or(usize::MAX);
        pos_a
            .cmp(&pos_b)
            .then(a.sequence.cmp(&b.sequence))
            .then(idx_a.cmp(idx_b))
    });

    Ok((
        indexed.into_iter().map(|(_, event)| event).collect(),
        run_position,
    ))
}

/// The session ids in a session's rotation lineage (root → current). Exposed for
/// callers outside the run-db context (e.g. the skyline watermark) that scope
/// their own session-keyed reads and must cover the same continuous transcript
/// the event loaders return.
pub fn session_lineage_ids(db: Arc<LocalDb>, session_id: &str) -> Result<Vec<String>, CairnError> {
    let session_id = session_id.to_string();
    run_query_db(async move { load_session_lineage_ids(&db, &session_id).await })
}

async fn load_events_for_session_after_count(
    db: &LocalDb,
    session_id: String,
    offset: i64,
) -> Result<Vec<Event>, CairnError> {
    let lineage = load_session_lineage_ids(db, &session_id).await?;
    load_lineage_events_after_count(db, &lineage, offset).await
}

async fn load_lineage_events_after_count(
    db: &LocalDb,
    lineage: &[String],
    offset: i64,
) -> Result<Vec<Event>, CairnError> {
    // Reuse the lineage-ordered stream the transcript renders so skyline bars stay
    // 1:1 with transcript rows across a cold-resume reseed rotation; `offset` skips
    // the prefix the skyline cache has already processed. New events only ever
    // append to the current (last) session in the lineage, so this prefix is
    // stable and the incremental append stays sound.
    let skip = usize::try_from(offset.max(0)).unwrap_or(usize::MAX);
    let lineage = lineage.to_vec();
    let mut reader = HistoryReader::new(db);
    if let Some(page) = reader
        .hot_sessions_after_count(&lineage, offset.max(0))
        .await
        .map_err(history_error)?
    {
        return Ok(page.into_events());
    }
    let run_position = lineage_run_positions(db, &lineage).await?;
    reader
        .prime_sessions_and_runs(&lineage, &run_position.keys().cloned().collect::<Vec<_>>())
        .await
        .map_err(history_error)?;
    let mut keys = Vec::new();
    for sid in &lineage {
        keys.extend(
            reader
                .session_event_keys(sid)
                .await
                .map_err(history_error)?,
        );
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
        rows.extend(
            reader
                .run_events_by_id(&run_id, &ids)
                .await
                .map_err(history_error)?,
        );
    }
    rows.sort_by_key(|row| order[&row.event.id]);
    Ok(rows.into_iter().map(|row| row.event).collect())
}

/// The edge after `last`, or `None` when its run is not one of the lineage's.
async fn edge_after(
    db: &LocalDb,
    lineage: &[String],
    last: &Event,
) -> Result<Option<SkylineEdge>, CairnError> {
    let (placeholders, mut binds) = text_in_list(lineage);
    binds.insert(0, Value::Text(last.run_id.clone()));
    let run = db
        .query_opt(
            format!("SELECT created_at, rowid FROM runs WHERE id = ? AND session_id IN ({placeholders})"),
            binds,
            |row| Ok((row.i64(0)?, row.i64(1)?)),
        )
        .await
        .map_err(CairnError::from)?;
    Ok(run.map(|(run_created_at, run_rowid)| SkylineEdge {
        run_created_at,
        run_rowid,
        sequence: i64::from(last.sequence),
    }))
}

/// The lineage runs ordered at or after the edge's run, as `(id, created_at,
/// rowid)` in lineage order. `created_at >= ?` is the range the session/created
/// index seeks; the rest only drops the edge's earlier same-second siblings.
fn lineage_runs_from_edge_sql(placeholders: &str) -> String {
    format!(
        "SELECT id, created_at, rowid FROM runs
         WHERE session_id IN ({placeholders}) AND created_at >= ? AND (created_at > ? OR rowid >= ?)
         ORDER BY created_at ASC, rowid ASC"
    )
}

async fn load_lineage_events_after_edge(
    db: &LocalDb,
    lineage: &[String],
    edge: SkylineEdge,
) -> Result<SkylineEvents, CairnError> {
    let (placeholders, mut binds) = text_in_list(lineage);
    binds.extend([
        Value::Integer(edge.run_created_at),
        Value::Integer(edge.run_created_at),
        Value::Integer(edge.run_rowid),
    ]);
    let runs: Vec<(String, i64, i64)> = db
        .query_all(lineage_runs_from_edge_sql(&placeholders), binds, |row| {
            Ok((row.text(0)?, row.i64(1)?, row.i64(2)?))
        })
        .await
        .map_err(CairnError::from)?;
    let mut reader = HistoryReader::new(db);
    let run_ids: Vec<String> = runs.iter().map(|(id, _, _)| id.clone()).collect();
    reader
        .prime_sessions_and_runs(lineage, &run_ids)
        .await
        .map_err(history_error)?;
    let sessions: HashSet<&str> = lineage.iter().map(String::as_str).collect();
    let mut events = Vec::new();
    let mut last_edge = Some(edge);
    for (run_id, run_created_at, run_rowid) in runs {
        let after = if run_rowid == edge.run_rowid {
            edge.sequence
        } else {
            i64::MIN
        };
        let rows = reader
            .run_events_after_sequence(&run_id, after)
            .await
            .map_err(history_error)?;
        for row in rows {
            if row
                .event
                .session_id
                .as_deref()
                .is_some_and(|session| sessions.contains(session))
            {
                last_edge = Some(SkylineEdge {
                    run_created_at,
                    run_rowid,
                    sequence: i64::from(row.event.sequence),
                });
                events.push(row.event);
            }
        }
    }
    Ok(SkylineEvents {
        events,
        edge: last_edge,
    })
}

async fn load_events_for_turn(db: &LocalDb, turn_id: String) -> Result<Vec<Event>, CairnError> {
    let mut rows = HistoryReader::new(db)
        .turn_events(&turn_id)
        .await
        .map_err(history_error)?
        .rows;
    sort_chat_order(&mut rows);
    Ok(rows.into_iter().map(|row| row.event).collect())
}

/// Fetch a single event with its full, unstripped `data` for on-demand detail /
/// raw rendering (CAIRN-1593). Reconstructs archival storage like the list
/// loaders, but never applies the lean read projection.
pub fn load_event_by_id(
    db: Arc<LocalDb>,
    run_id: &str,
    event_id: &str,
) -> Result<Option<Event>, CairnError> {
    let run_id = run_id.to_string();
    let ids = [event_id.to_string()];
    run_query_db(async move {
        let rows = HistoryReader::new(&db)
            .run_events_by_id(&run_id, &ids)
            .await
            .map_err(history_error)?;
        Ok(rows.into_iter().next().map(|row| row.event))
    })
}

/// Whether the transcript list renders nothing from an event type's body.
///
/// Kept in step with `RENDERED_SYSTEM_EVENTS` and `isMainAgentTranscriptEvent`
/// in `src/components/chat/flattenTranscript.tsx`: `result:*`, `system:init`
/// and `system:status` are dropped there outright, and a `user:seed` renders as
/// a body-less divider. These are also the heaviest rows a transcript carries —
/// a seed holds a whole prior-context digest — so withholding them is most of
/// what keeps a page small. The flatten parity test in `flattenTranscript.test`
/// fails if a renderer starts reading one of these bodies.
fn body_is_unrendered(event_type: &str) -> bool {
    UNRENDERED_EVENT_TYPES.contains(&event_type)
        || UNRENDERED_EVENT_TYPE_PREFIXES
            .iter()
            .any(|prefix| event_type.starts_with(prefix))
}

const UNRENDERED_EVENT_TYPES: &[&str] = &["user:seed", "system:init", "system:status"];
const UNRENDERED_EVENT_TYPE_PREFIXES: &[&str] = &["result:"];

/// [`body_is_unrendered`] as a SQL predicate over `event_type`, built from the
/// same lists so the two cannot drift.
fn unrendered_sql_predicate() -> String {
    UNRENDERED_EVENT_TYPES
        .iter()
        .map(|event_type| format!("event_type = '{event_type}'"))
        .chain(
            UNRENDERED_EVENT_TYPE_PREFIXES
                .iter()
                .map(|prefix| format!("event_type LIKE '{prefix}%'")),
        )
        .collect::<Vec<_>>()
        .join(" OR ")
}

/// What a transcript list leaves unread: an unrendered event's `data` and
/// `data_blob` are projected as empty, so the engine never reads their pages.
/// Those bodies are the heaviest rows a transcript holds (a single seed digest
/// runs to megabytes), and a page that read them only to drop them would pay
/// for the whole payload the list withholds. The row parses as an ordinary
/// event; [`withhold_unrendered_body`] then writes its envelope.
fn list_bodies() -> &'static BodyProjection {
    static BODIES: std::sync::OnceLock<BodyProjection> = std::sync::OnceLock::new();
    BODIES.get_or_init(|| {
        BodyProjection::new(
            &unrendered_sql_predicate(),
            body_is_unrendered,
            withhold_unrendered_body,
        )
    })
}

/// Replace an unrendered body with an envelope of what the list does read (type,
/// session, parent tool use) and `bodyWithheld: true`. Decided from the
/// `event_type` column, so a withheld body is never parsed, and an archived one
/// never decompressed or fetched: the row is handed to reconstruction as a
/// plain stored row.
fn withhold_unrendered_body(event: &mut Event) {
    event.data = serde_json::json!({
        "eventType": event.event_type,
        "sessionId": event.session_id,
        "parentToolUseId": event.parent_tool_use_id,
        "bodyWithheld": true,
    })
    .to_string();
    event.storage_mode = None;
    event.content_commit = None;
    event.content_change_id = None;
    event.content_render_sha = None;
    event.data_blob = None;
    event.codec = None;
}

/// Strip cached read tool-result bodies from `events` and attach per-segment
/// token counts (CAIRN-1593). A row in `event_read_tokens` both carries the
/// counts and signals "this event is a read result", so any event with a cache
/// row gets its `tool_result` blanked and `read_segments` set.
///
/// When the originating read tool call is present in this same batch (full
/// session and per-run loads carry the assistant event), missing cache rows are
/// backfilled first so historical reads gain counts uniformly. Deltas that do
/// not include the assistant event rely on the ingest-time cache populated when
/// the result was recorded.
///
/// Kept strictly out of the skyline event-load path, which needs real bodies to
/// compute bar line counts.
async fn apply_lean_read_projection(
    db: &LocalDb,
    reader: &mut HistoryReader<'_>,
    events: &mut [Event],
) -> Result<(), CairnError> {
    if events.is_empty() {
        return Ok(());
    }

    // Correlate tool_use_id -> input paths for read tool calls visible here.
    let mut read_tool_paths: std::collections::HashMap<String, Vec<String>> =
        std::collections::HashMap::new();
    for event in events.iter() {
        if body_is_unrendered(&event.event_type) {
            continue;
        }
        let Ok(parsed) = serde_json::from_str::<StoredTranscriptEvent>(&event.data) else {
            continue;
        };
        if let Some(tool_uses) = parsed.tool_uses {
            for tool in tool_uses {
                if crate::runs::read_tokens::is_read_tool(&tool.name) {
                    read_tool_paths.insert(
                        tool.id,
                        crate::runs::read_tokens::extract_paths(&tool.input),
                    );
                }
            }
        }
    }

    // Candidate tool_result events: every one is checked against the cache;
    // read-correlated ones can be backfilled on a miss.
    #[derive(Clone)]
    struct Candidate {
        event_id: String,
        run_id: String,
        body: Option<String>,
        expected: Vec<String>,
        is_read: bool,
    }
    let mut candidates: Vec<Candidate> = Vec::new();
    for event in events.iter() {
        if event.event_type != "tool_result" {
            continue;
        }
        let Ok(parsed) = serde_json::from_str::<StoredTranscriptEvent>(&event.data) else {
            continue;
        };
        let (is_read, expected) = match parsed.tool_use_id.as_deref() {
            Some(id) => match read_tool_paths.get(id) {
                Some(paths) => (true, paths.clone()),
                None => (false, Vec::new()),
            },
            None => (false, Vec::new()),
        };
        candidates.push(Candidate {
            event_id: event.id.clone(),
            run_id: event.run_id.clone(),
            body: parsed.tool_result,
            expected,
            is_read,
        });
    }
    if candidates.is_empty() {
        return Ok(());
    }

    // Phase 1 (hot path): read existing cache rows. The common live case — a
    // freshly-streamed read whose row ingest already wrote — stays read-only.
    let candidate_ids: Vec<(String, String)> = candidates
        .iter()
        .map(|c| (c.run_id.clone(), c.event_id.clone()))
        .collect();
    let stored = reader
        .read_segments(&candidate_ids)
        .await
        .map_err(history_error)?;
    let mut segments_by_event: std::collections::HashMap<String, Vec<ReadSegmentTokens>> = stored
        .json
        .into_iter()
        .map(|(event_id, json)| {
            let segments = serde_json::from_str(&json).unwrap_or_default();
            (event_id, segments)
        })
        .collect();

    // Phase 2 (backfill): only when a correlated read result has no cache row
    // (historical events from before ingest, or a delta missing its assistant).
    // This is the one path that takes a write lock. A row read from a pack has
    // no hot event for a cache row to hang from, and its cache rows were frozen
    // into the pack, so a miss there stays a miss.
    let backfill: Vec<Candidate> = candidates
        .into_iter()
        .filter(|c| {
            c.is_read
                && c.body.is_some()
                && !segments_by_event.contains_key(&c.event_id)
                && !stored.pack_runs.contains(&c.run_id)
        })
        .collect();
    if !backfill.is_empty() {
        let now = chrono::Utc::now().timestamp();
        let computed: std::collections::HashMap<String, Vec<ReadSegmentTokens>> = db
            .write(move |conn| {
                let backfill = backfill.clone();
                Box::pin(async move {
                    let mut computed: std::collections::HashMap<String, Vec<ReadSegmentTokens>> =
                        std::collections::HashMap::new();
                    for cand in backfill {
                        let body = cand.body.unwrap_or_default();
                        let meter =
                            crate::token_meters::meter_for_run_conn(conn, &cand.run_id).await?;
                        let segs = crate::runs::read_tokens::read_segment_tokens(
                            &body,
                            &cand.expected,
                            meter,
                        );
                        let total: i64 = segs.iter().map(|s| s.tokens).sum();
                        let json = serde_json::to_string(&segs).unwrap_or_default();
                        conn.execute(
                            "INSERT OR REPLACE INTO event_read_tokens
                                (event_id, segments_json, total_tokens, created_at)
                             VALUES (?1, ?2, ?3, ?4)",
                            params![cand.event_id.as_str(), json.as_str(), total, now],
                        )
                        .await?;
                        computed.insert(cand.event_id, segs);
                    }
                    Ok(computed)
                })
            })
            .await
            .map_err(CairnError::from)?;
        segments_by_event.extend(computed);
    }

    if segments_by_event.is_empty() {
        return Ok(());
    }

    for event in events.iter_mut() {
        if let Some(segs) = segments_by_event.get(&event.id) {
            event.data = strip_read_body(&event.data);
            event.read_segments = Some(segs.clone());
        }
    }
    Ok(())
}

/// Blank the `tool_result` body of a serialized tool-result event, leaving every
/// other field (including `isError`) intact. On a read result the body is the
/// only large payload — `raw` already had its content stripped at ingest — so
/// nulling it removes the read text from the list payload while keeping the
/// event renderable (the detail/raw surfaces re-fetch the full body on demand).
/// Marked `bodyWithheld`, the one marker every list-stripped body carries.
fn strip_read_body(data: &str) -> String {
    match serde_json::from_str::<serde_json::Value>(data) {
        Ok(mut value) => {
            if let Some(obj) = value.as_object_mut() {
                obj.insert("toolResult".to_string(), serde_json::Value::Null);
                obj.insert("bodyWithheld".to_string(), serde_json::Value::Bool(true));
            }
            serde_json::to_string(&value).unwrap_or_else(|_| data.to_string())
        }
        Err(_) => data.to_string(),
    }
}

/// Every event of the session inserted after `cursor`, in insertion (rowid)
/// order, and the cursor past them. Only the current session is read: a
/// lineage is written strictly one session after another, so nothing lands in
/// a predecessor once it has been rotated away from. Insertion order is not
/// transcript order (a streamed message is inserted at finalize but sits at the
/// sequence it reserved when it opened), so the caller places each event by
/// its position. Uses idx_events_session_id.
async fn load_session_events_after(
    reader: &mut HistoryReader<'_>,
    session_id: &str,
    cursor: i64,
) -> Result<(Vec<Event>, Option<i64>), CairnError> {
    let page = reader
        .session_events_after(
            session_id,
            None,
            cursor,
            EventFilter::projecting(list_bodies()),
        )
        .await
        .map_err(history_error)?;
    // Echo the cursor when the delta is empty so the caller holds position.
    let last_rowid = page.last_rowid.or(Some(cursor));
    Ok((page.into_events(), last_rowid))
}

fn message_streams_for_turn(
    db: Arc<LocalDb>,
    turn_id: &str,
) -> Result<Option<ActiveMessageStream>, CairnError> {
    let turn_id = turn_id.to_string();
    let query_db = db.clone();
    let stream_id =
        run_query_db(async move { active_stream_id_for_turn(&query_db, turn_id).await })?;

    match stream_id {
        Some(stream_id) => read_active_stream(db, &stream_id).map_err(CairnError::Internal),
        None => Ok(None),
    }
}

async fn active_stream_id_for_turn(
    db: &LocalDb,
    turn_id: String,
) -> Result<Option<String>, CairnError> {
    db.query_opt(
        "SELECT id
         FROM message_streams
         WHERE turn_id = ?1
           AND status IN ('open', 'finalizing')
         ORDER BY created_at ASC
         LIMIT 1",
        params![turn_id.as_str()],
        |row| row.text(0),
    )
    .await
    .map_err(CairnError::from)
}

async fn load_pending_prompt(db: &LocalDb, run_id: String) -> Result<Option<Prompt>, CairnError> {
    db.query_opt(
        format!(
            "SELECT {PROMPT_COLUMNS}
             FROM prompts
             WHERE run_id = ?1
               AND response IS NULL
               AND withdrawn_at IS NULL
             ORDER BY created_at DESC
             LIMIT 1"
        ),
        params![run_id.as_str()],
        prompt_from_row,
    )
    .await
    .map_err(CairnError::from)
}

async fn load_pending_prompt_for_job(
    db: &LocalDb,
    job_id: String,
) -> Result<Option<Prompt>, CairnError> {
    let Some(turn_id) = db
        .query_opt(
            "SELECT current_turn_id
             FROM jobs
             WHERE id = ?1",
            params![job_id.as_str()],
            |row| row.opt_text(0),
        )
        .await
        .map_err(CairnError::from)?
        .flatten()
    else {
        return Ok(None);
    };

    db.query_opt(
        format!(
            "SELECT {PROMPT_COLUMNS}
             FROM prompts
             WHERE turn_id = ?1
               AND response IS NULL
               AND withdrawn_at IS NULL
             ORDER BY created_at DESC
             LIMIT 1"
        ),
        params![turn_id.as_str()],
        prompt_from_row,
    )
    .await
    .map_err(CairnError::from)
}

/// Settle every shared Codex app-server an earlier boot recorded: stop the ones
/// still provably running ([`crate::agent_process::orphan::reap_pool_servers`]),
/// then forget every one whose end is settled, so nothing a predecessor started
/// stays charged once it is gone. One that could not be confirmed stopped
/// keeps its open row and its charge. A server this boot started (its id names
/// `boot_at`) is never touched.
pub(crate) async fn reconcile_pool_servers(
    db: &LocalDb,
    processes: &dyn crate::agent_process::orphan::ProcessTable,
    boot_at: i64,
) -> Result<(), CairnError> {
    let ours = format!("codex-pool-{boot_at}-");
    let earlier: Vec<crate::agent_process::orphan::RecordedPoolServer> =
        cairn_db::storage::pool_servers(db)
            .await
            .map_err(CairnError::from)?
            .into_iter()
            .filter(|server| !server.server_id.starts_with(&ours))
            .map(|server| crate::agent_process::orphan::RecordedPoolServer {
                exited: server.exited_at.is_some(),
                server_id: server.server_id,
                pid: server.pid,
                start_token: server.start_token,
                boot_id: server.boot_id,
            })
            .collect();
    if earlier.is_empty() {
        return Ok(());
    }
    let this_boot = cairn_common::process_identity::boot_id();
    let sweep =
        crate::agent_process::orphan::reap_pool_servers(processes, &earlier, this_boot.as_deref());
    log::info!(
        "startup recovery: {} shared Codex server(s) from earlier boots, {} signalled, {} not confirmed stopped",
        earlier.len(),
        sweep.signalled.len(),
        sweep.unconfirmed.len()
    );
    // A server not confirmed stopped may still be running: its row stays open,
    // charged, and the next boot tries again with the identity it records.
    let ids: Vec<String> = earlier
        .into_iter()
        .map(|server| server.server_id)
        .filter(|id| !sweep.unconfirmed.contains(id))
        .collect();
    cairn_db::storage::delete_pool_servers(db, &ids)
        .await
        .map_err(CairnError::from)
}

/// Mark every run left non-terminal by a PREDECESSOR host as crashed, and stop any
/// of their processes that outlived it.
///
/// The sweep used to be blind twice over. It recorded `exit_reason = 'crash'` for a
/// death it had neither caused nor confirmed, while whatever was still running kept
/// running; and it selected every non-terminal row regardless of who spawned it.
/// The second part became dangerous the moment the sweep started sending signals:
/// the transport is already serving when startup recovery runs, so a run created in
/// that window would have appeared in this candidate set, been matched in `ps` by
/// its own session id, and had the current host SIGTERM an agent it had just
/// spawned.
///
/// So ownership is now enforced rather than assumed, through the same
/// [`crate::runs::ownership::predates_host_boot`] boundary the tool-serving fence
/// uses: only runs that positively predate this host are candidates. A run this
/// host spawned is neither signalled nor rewritten, however non-terminal it looks.
///
/// The row then distinguishes a run whose process this sweep actually stopped
/// ([`ORPHAN_REAPED_EXIT_REASON`]) from one merely presumed dead (`crash`), so the
/// forensics for the next incident say which happened.
async fn reconcile_stale_runs_db(
    db: Arc<LocalDb>,
    processes: &dyn crate::agent_process::orphan::ProcessTable,
    boot_at: i64,
    claimed_job_ids: std::collections::HashSet<String>,
    admitted_run_ids: std::collections::HashSet<String>,
) -> Result<ReconcileResult, CairnError> {
    // Filtered in Rust rather than SQL so the boundary has exactly one definition
    // and cannot drift from the fence's. The candidate set is only non-terminal
    // runs, so the rows read are few.
    let stale: Vec<(String, Option<String>, Option<String>)> = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id, session_id, started_at, created_at, job_id
                         FROM runs
                         WHERE status IN ('starting', 'live')",
                        (),
                    )
                    .await?;
                let mut stale = Vec::new();
                while let Some(row) = rows.next().await? {
                    let (id, session_id) = (row.text(0)?, row.opt_text(1)?);
                    if !admitted_run_ids.contains(&id)
                        && crate::runs::ownership::predates_host_boot(
                            row.opt_i64(2)?,
                            row.i64(3)?,
                            boot_at,
                        )
                    {
                        stale.push((id, session_id, row.opt_text(4)?));
                    }
                }
                Ok(stale)
            })
        })
        .await
        .map_err(CairnError::from)?;
    reconcile_pool_servers(&db, processes, boot_at).await?;
    // Signalling happens BEFORE the rows are written, so each row records the
    // outcome it actually had rather than being corrected afterwards.
    let session_ids: Vec<String> = stale.iter().filter_map(|(_, s, _)| s.clone()).collect();
    let reaped = crate::agent_process::orphan::reap_sessions(processes, &session_ids);

    db.write(move |conn| {
        let stale = stale.clone();
        let reaped = reaped.clone();
        let claimed_job_ids = claimed_job_ids.clone();
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp();

            let mut turn_count = 0usize;
            let mut reaped_count = 0usize;
            let mut stale_run_count = 0usize;
            let mut reproject_job_ids = std::collections::HashSet::new();
            let mut swept_turns = Vec::new();
            for (run_id, session_id, job_id) in &stale {
                let was_reaped = session_id
                    .as_deref()
                    .is_some_and(|session_id| reaped.iter().any(|s| s == session_id));
                let exit_reason = if was_reaped {
                    ORPHAN_REAPED_EXIT_REASON
                } else {
                    "crash"
                };
                let Some(settled_turns) = settle_stale_run(
                    conn,
                    run_id,
                    exit_reason,
                    StaleRunSettlement::HostRestart,
                    now,
                )
                .await?
                else {
                    continue;
                };
                stale_run_count += 1;
                if was_reaped {
                    reaped_count += 1;
                }
                turn_count += settled_turns.len();
                swept_turns.extend(settled_turns);
                // Every job whose run this sweep settled is re-derived, whether
                // or not a turn was stranded on the run: its cached `running`
                // was written for a run that no longer exists, and nothing else
                // re-derives a job no process will ever finalize.
                if let Some(job_id) = job_id {
                    if !claimed_job_ids.contains(job_id) {
                        reproject_job_ids.insert(job_id.clone());
                    }
                }
            }

            // Upgrade repair: a release whose delegated-wait park pointed the
            // job's head back at the turn that spawned the wait, after a later
            // turn had already begun, left the job headed by a turn with a
            // successor. Every continuation builds on the head and refuses a
            // turn that has one, so the job could never resume, not even when
            // messaged. Re-point each such head at the tail of its turn chain.
            // A sound database selects nothing. Single-table shape, as below.
            let mut rows = conn
                .query(
                    "SELECT j.id, j.current_turn_id
                     FROM jobs j
                     WHERE j.status NOT IN ('complete', 'cancelled', 'failed')
                       AND EXISTS (
                           SELECT 1 FROM turns s
                           WHERE s.predecessor_id = j.current_turn_id
                             AND s.job_id = j.id
                       )",
                    (),
                )
                .await?;
            let mut stale_heads = Vec::new();
            while let Some(row) = rows.next().await? {
                stale_heads.push((row.text(0)?, row.text(1)?));
            }
            drop(rows);
            for (job_id, head) in &stale_heads {
                if claimed_job_ids.contains(job_id) {
                    continue;
                }
                let Some(tail) = turn_chain_tail(conn, job_id, head).await? else {
                    log::warn!("Job {job_id}'s turn chain from {head} does not end; its head is left alone");
                    continue;
                };
                let moved = conn
                    .execute(
                        "UPDATE jobs SET current_turn_id = ?1 WHERE id = ?2 AND current_turn_id = ?3",
                        params![tail.id.as_str(), job_id.as_str(), head.as_str()],
                    )
                    .await?;
                if moved != 1 {
                    continue;
                }
                let _ = cairn_db::stored_status::jobs::set_head_turn(
                    conn,
                    job_id,
                    cairn_db::stored_status::jobs::HeadTurn::of(
                        &tail.state,
                        &tail.start_reason,
                        tail.run_id.as_deref(),
                        tail.end_reason.as_deref(),
                    ),
                    now,
                )
                .await?;
                conn.on_commit(cairn_db::admission_hint::evidence_changed);
                log::warn!(
                    "Re-pointed job {job_id}'s head from {head}, which already had a successor, to its latest turn {}",
                    tail.id
                );
                reproject_job_ids.insert(job_id.clone());
            }

            // Select only after stale runs have settled. A predecessor's resume
            // run can be the sole active run hiding a runless pending head; once
            // that run is crashed, the same boot must see and cancel the turn.
            let mut rows = conn
                .query(
                    concat!("SELECT t.id, t.job_id
                     FROM turns t
                     WHERE t.state = 'pending'
                       AND t.run_id IS NULL
                       AND t.job_id IS NOT NULL
                       AND t.created_at < ?1
                       AND NOT EXISTS (
                           SELECT 1 FROM runs r
                           WHERE r.job_id = t.job_id
                             AND r.status IN ('starting', 'live')
                       )
                       -- An installed message replacement's turn is its
                       -- durable launch intent, relaunched after this sweep.
                       AND NOT EXISTS (
                           SELECT 1 FROM message_replacements m
                           WHERE m.new_turn_id = t.id AND m.stage = 'installed'
                       )
                       AND NOT EXISTS (
                           SELECT 1 FROM permission_requests pr
                           WHERE ", cairn_db::permission_owns_successor_sql!(), "
                       )"),
                    params![boot_at],
                )
                .await?;
            let mut orphaned_pending = Vec::new();
            while let Some(row) = rows.next().await? {
                let turn_id = row.text(0)?;
                let job_id = row.text(1)?;
                if !claimed_job_ids.contains(&job_id) {
                    orphaned_pending.push((turn_id, job_id));
                }
            }
            drop(rows);

            let mut orphaned_pending_count = 0usize;
            for (turn_id, job_id) in &orphaned_pending {
                let updated = conn
                    .execute(
                        "UPDATE turns
                         SET state = 'cancelled',
                             end_reason = 'orphaned_pending',
                             ended_at = ?1,
                             updated_at = ?1
                         WHERE id = ?2
                           AND state = 'pending'
                           AND run_id IS NULL
                           AND NOT EXISTS (
                               SELECT 1 FROM runs r
                               WHERE r.job_id = turns.job_id
                                 AND r.status IN ('starting', 'live')
                           )",
                        params![now, turn_id.as_str()],
                    )
                    .await?;
                if updated > 0 {
                    let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                        conn,
                        turn_id,
                        cairn_db::stored_status::jobs::HeadTurn::Idle,
                        now,
                    )
                    .await?;
                }
                conn.on_commit(cairn_db::admission_hint::evidence_changed);
                if updated > 0 {
                    use cairn_db::stored_status::notifications as stored;
                    let _ =
                        stored::turn_state_written(conn, turn_id, stored::FailureOwner::Operator)
                            .await?;
                    orphaned_pending_count += 1;
                    reproject_job_ids.insert(job_id.clone());
                    swept_turns.push(SettledTurn {
                        job_id: Some(job_id.clone()),
                        run_id: None,
                        turn_id: turn_id.clone(),
                        outcome: SettledTurnOutcome::OrphanedPending,
                    });
                }
            }

            // Upgrade repair: a previous release may already have terminalized
            // the orphaned turn while the unbounded sweep guard left its job
            // cached as Running. Reconsider those same orphan facts on every boot
            // until the projection has been repaired. This remains part of the
            // existing stale-run reconciliation; it creates no second sweep.
            //
            // Both repair selections below keep `jobs` as the only table in FROM
            // and reach the job's latest turn through a correlated subquery in
            // WHERE. Written as `jobs JOIN turns ON turns.id = (subquery)`, the
            // planner is free to drive the join from `turns`, and on a real
            // database it does: every turn row then re-runs the sorted subquery
            // against every running job (~84k × ~1.2k evaluations), which held
            // startup recovery — and every mutation invoke behind it — for tens
            // of minutes (CAIRN-4742 follow-up). A single-table select has no
            // join order to get wrong: one indexed `idx_turns_job_id` probe per
            // running job.
            let mut rows = conn
                .query(
                    "SELECT j.id
                     FROM jobs j
                     WHERE j.status = 'running'
                       AND EXISTS (
                           SELECT 1 FROM turns t
                           WHERE t.id = (
                               SELECT latest.id FROM turns latest
                               WHERE latest.job_id = j.id
                               ORDER BY latest.created_at DESC, latest.sequence DESC
                               LIMIT 1
                           )
                             AND t.state = 'cancelled'
                             AND t.end_reason = 'orphaned_pending'
                       )
                       AND NOT EXISTS (
                           SELECT 1 FROM runs r
                           WHERE r.job_id = j.id
                             AND r.status IN ('starting', 'live')
                       )",
                    (),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let job_id = row.text(0)?;
                if !claimed_job_ids.contains(&job_id) {
                    reproject_job_ids.insert(job_id);
                }
            }

            // Upgrade repair: a release in which a warm provider run counted as
            // work liveness left artifact producers cached `running` after their
            // turn had already settled, so the DAG never advanced past a
            // confirmed Plan or create-PR. Those jobs receive no further turn-end
            // recompute once their session goes quiet, so reconsider the same
            // facts at boot. Like the orphan repair above, this is a
            // re-derivation and not an assertion: a job whose facts still say
            // Running is written Running.
            let mut rows = conn
                .query(
                    "SELECT j.id
                     FROM jobs j
                     WHERE j.status = 'running'
                       AND (
                           SELECT latest.state FROM turns latest
                           WHERE latest.job_id = j.id
                           ORDER BY latest.created_at DESC, latest.sequence DESC
                           LIMIT 1
                       ) IN ('complete', 'failed')",
                    (),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let job_id = row.text(0)?;
                if !claimed_job_ids.contains(&job_id) {
                    reproject_job_ids.insert(job_id);
                }
            }

            // Upgrade repair: before resolution settled each job's projection,
            // a merged or closed issue could keep jobs cached running, pending,
            // idle, or blocked indefinitely — cancelled by nothing, because
            // they were not live when it resolved, or relaunched afterwards by
            // a late push. Re-deriving them on a resolved issue settles each to
            // its recorded outcome or Cancelled, quietly. Same single-table
            // shape as above: `issues` is reached by primary key inside EXISTS,
            // once per candidate job.
            let mut rows = conn
                .query(
                    concat!("SELECT j.id
                     FROM jobs j
                     WHERE j.status IN ('running', 'pending', 'idle', 'blocked')
                       AND j.thread_id IS NULL
                       AND EXISTS (
                           SELECT 1 FROM issues i
                           WHERE i.id = j.issue_id
                             AND i.status IN (", cairn_db::resolved_issue_statuses_sql!(), ")
                       )
                       AND NOT EXISTS (
                           SELECT 1 FROM runs r
                           WHERE r.job_id = j.id
                             AND r.status IN ('starting', 'live')
                       )"),
                    (),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let job_id = row.text(0)?;
                if !claimed_job_ids.contains(&job_id) {
                    reproject_job_ids.insert(job_id);
                }
            }

            // Upgrade repair: a release that projected every job carrying a
            // `thread_id` by liveness alone — the session's rule — left the
            // tasks a thread spawned cached `idle` once their work ended, never
            // Complete, so no parent was ever told. The forward fix limits that
            // rule to the session job; these are the residue.
            //
            // Only `idle` is selected, so the selection empties once repaired.
            // Under the fixed projection a delegated task cannot derive Idle: its
            // packet always carries an output contract, so it requires output and
            // is not long-running. A task cached `running` by a host crash is
            // deliberately not selected: the stale-run settlement above marks its
            // turn `host_restart` and re-derives it to Pending, and the boot
            // resume relaunches it once after the callback gateway is ready.
            //
            // `idle` alone does not mean finished, though. Under the defect a task
            // legitimately parked mid-work also read `idle`: one waiting on its
            // own question, permission, durable wait, or sub-task. The caller
            // SETTLES these (anything without a recorded outcome becomes
            // Cancelled, which is sticky), so settling a parked task would cancel
            // live work and tell its parent it was over. A candidate must
            // therefore have stopped, and own nothing still waiting:
            //
            // - its latest turn is terminal —
            //   complete, failed, interrupted or cancelled, never yielded,
            //   pending or running. A yielded turn is a wait in progress,
            //   including a wait on the task's own sub-tasks;
            // - no prompt it raised is unanswered and not withdrawn;
            // - no permission it requested is pending;
            // - no `agent_waits` row of its own is pending or resolving.
            //
            // The one exception to the turn rule is a node-less task with no
            // turn and no run at all (a Thread-agent task created and never
            // launched). A node-less job has no DAG node to claim it, and every
            // node-less launch path starts a run as it creates the job, so one
            // that has neither can never start: settling it Cancelled records
            // what already happened. A node-backed task without a turn is NOT
            // excepted, since its next sweep derives Pending and the DAG may still
            // launch it.
            //
            // Single-table shape, as above: every other table is reached from
            // `j` inside a correlated EXISTS or scalar subquery.
            let mut rows = conn
                .query(
                    &format!(
                        "SELECT j.id
                         FROM jobs j
                         WHERE j.status = 'idle'
                           AND j.thread_id IS NOT NULL
                           AND j.execution_id IS NOT NULL
                           AND NOT (CASE WHEN {} THEN 1 ELSE 0 END)
                           AND NOT EXISTS (
                               SELECT 1 FROM runs r
                               WHERE r.job_id = j.id
                                 AND r.status IN ('starting', 'live')
                           )
                           AND (
                               (
                                   SELECT latest.state FROM turns latest
                                   WHERE latest.job_id = j.id
                                   ORDER BY latest.created_at DESC, latest.sequence DESC
                                   LIMIT 1
                               ) IN ('complete', 'failed', 'interrupted', 'cancelled')
                               OR (
                                   j.recipe_node_id IS NULL
                                   AND NOT EXISTS (SELECT 1 FROM turns t WHERE t.job_id = j.id)
                                   AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.job_id = j.id)
                               )
                           )
                           AND NOT EXISTS (
                               SELECT 1 FROM prompts p JOIN runs r ON p.run_id = r.id
                               WHERE r.job_id = j.id
                                 AND p.response IS NULL AND p.withdrawn_at IS NULL
                           )
                           AND NOT EXISTS (
                               SELECT 1 FROM permission_requests pr JOIN runs r ON pr.run_id = r.id
                               WHERE COALESCE(pr.job_id, r.job_id) = j.id AND {pending_card}
                           )
                           AND NOT EXISTS (
                               SELECT 1 FROM agent_waits w
                               WHERE w.job_id = j.id AND w.state IN ('pending', 'resolving')
                           )",
                        cairn_db::lineage::SESSION_JOB_SHAPE,
                        pending_card = cairn_db::pending_permission_card_sql!(),
                    ),
                    (),
                )
                .await?;
            let mut stranded_thread_task_ids = Vec::new();
            while let Some(row) = rows.next().await? {
                let job_id = row.text(0)?;
                if !claimed_job_ids.contains(&job_id) {
                    stranded_thread_task_ids.push(job_id);
                }
            }
            drop(rows);

            // A node job's launch is two steps the host cannot make atomic: DAG
            // advancement claims it (`pending -> running`, stamping
            // `started_at`) and commits, and only then does the host prepare its
            // branch and insert its first run. A host that stops between the two
            // leaves a claim with no turn and no run. The stale-run settlement
            // above never sees it, because it starts from runs, and no later
            // advancement claims it, because advancement claims only Pending
            // jobs. Left alone it reads Running forever and holds a cap slot.
            //
            // `started_at` before this boot makes the claim a predecessor's: a
            // claim stamped during this boot is a launch this host may still be
            // preparing, and the in-memory launch claims cover the rest. A
            // Pending job that was claimed once and never launched is the same
            // fault one step later (a repair re-derived it and the advance it
            // owed was lost), so it is selected too. A job parked on an active
            // launch hold is not stranded: the hold owns its relaunch.
            //
            // Node jobs only. A node-less job has no DAG node to claim it, and
            // every node-less launch path inserts its run as it creates the job.
            // Single-table shape, as above.
            let mut rows = conn
                .query(
                    &format!(
                        "SELECT j.id
                         FROM jobs j
                         WHERE j.status IN ('running', 'pending')
                           AND j.recipe_node_id IS NOT NULL
                           AND NOT (CASE WHEN {} THEN 1 ELSE 0 END)
                           AND j.started_at IS NOT NULL
                           AND j.started_at < ?1
                           AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.job_id = j.id)
                           AND NOT EXISTS (SELECT 1 FROM turns t WHERE t.job_id = j.id)
                           AND NOT EXISTS (
                               SELECT 1 FROM provider_limit_holds h
                               WHERE h.job_id = j.id AND h.state = 'active'
                           )
                           AND EXISTS (
                               SELECT 1 FROM executions e
                               WHERE e.id = j.execution_id
                                 AND e.status = 'running'
                                 AND {}
                           )",
                        cairn_db::lineage::SESSION_JOB_SHAPE,
                        cairn_db::live_execution_sql!()
                    ),
                    params![boot_at],
                )
                .await?;
            let mut never_launched_job_ids = Vec::new();
            while let Some(row) = rows.next().await? {
                let job_id = row.text(0)?;
                if !claimed_job_ids.contains(&job_id) {
                    never_launched_job_ids.push(job_id);
                }
            }

            Ok(ReconcileResult {
                stale_run_count,
                turn_count,
                reaped_count,
                orphaned_pending_count,
                reproject_job_ids: reproject_job_ids.into_iter().collect(),
                stranded_thread_task_ids,
                never_launched_job_ids,
                settled_turns: swept_turns,
            })
        })
    })
    .await
    .map_err(CairnError::from)
}

/// The turn a chain of successors ends on, with the columns its job's stored
/// head is derived from.
struct TurnChainTail {
    id: String,
    state: String,
    start_reason: String,
    run_id: Option<String>,
    end_reason: Option<String>,
}

/// More successors than any real turn chain past a misplaced head holds.
const TURN_CHAIN_WALK_LIMIT: usize = 4096;

/// The tail of `job_id`'s turn chain from `turn_id`: each turn's latest
/// successor in the job, followed until one has none. `None` when the walk
/// does not end within [`TURN_CHAIN_WALK_LIMIT`], so a cycle cannot hold
/// startup.
async fn turn_chain_tail(
    conn: &TrackedConnection,
    job_id: &str,
    turn_id: &str,
) -> DbResult<Option<TurnChainTail>> {
    let mut current = turn_id.to_string();
    for _ in 0..TURN_CHAIN_WALK_LIMIT {
        let mut rows = conn
            .query(
                "SELECT id FROM turns WHERE predecessor_id = ?1 AND job_id = ?2
                 ORDER BY sequence DESC, created_at DESC LIMIT 1",
                params![current.as_str(), job_id],
            )
            .await?;
        let next = match rows.next().await? {
            Some(row) => Some(row.text(0)?),
            None => None,
        };
        drop(rows);
        if let Some(next) = next {
            current = next;
            continue;
        }
        let mut rows = conn
            .query(
                "SELECT state, start_reason, run_id, end_reason FROM turns WHERE id = ?1",
                params![current.as_str()],
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        return Ok(Some(TurnChainTail {
            state: row.text(0)?,
            start_reason: row.text(1)?,
            run_id: row.opt_text(2)?,
            end_reason: row.opt_text(3)?,
            id: current,
        }));
    }
    Ok(None)
}

/// Settle one stale run: mark it `crashed` with `exit_reason`, terminalize the
/// turns it stranded, and
/// withdraw its still-queued admission request (ordinary or call) in the same
/// write, so the queue never carries a launch whose run is already over. A
/// call row past `queued` may have a process behind it, so it is not touched
/// here: the caller hands the settled run to the call-release path, which
/// stops that process as it releases the row. Returns the turns settled, or
/// `None` when the run was no longer non-terminal and nothing was written.
///
/// The status is re-checked inside the UPDATE rather than trusted from the
/// caller's read. Every caller decides staleness outside this write — the
/// startup sweep spends up to a second signalling processes first, the
/// in-session reaper reads its candidates before taking the write — and a run
/// can legitimately finalize in that window. Without the guard, a real outcome
/// would be overwritten with an invented crash.
///
/// Shared so "what settling a stale run means" has exactly one definition:
/// [`reconcile_stale_runs`] owns the question at startup, and
/// [`crate::runs::reap`] owns it inside a live session.
///
/// The stranded turns settle by `settlement`:
///
/// - [`StaleRunSettlement::HostRestart`]: `running -> interrupted` and
///   `pending -> cancelled`, both with end reason `host_restart`. A pending turn
///   never reached its provider, so it is cancelled (resumable) rather than
///   failed. An attention delivery stamped into it returns to the pending
///   queue when its run never started, which is the only case the sweep can
///   prove the prompt never reached a process.
/// - [`StaleRunSettlement::Reaped`]: `running -> interrupted` and
///   `pending -> failed`, with no end reason.
pub async fn settle_stale_run(
    conn: &TrackedConnection,
    run_id: &str,
    exit_reason: &str,
    settlement: StaleRunSettlement,
    now: i64,
) -> DbResult<Option<Vec<SettledTurn>>> {
    let recorded_reason = codex_retry_terminal_for_run(conn, run_id).await?;
    let exit_reason = match recorded_reason {
        Some(reason) => reason.exit_reason(),
        None => exit_reason,
    };
    let updated = conn
        .execute(
            "UPDATE runs
             SET status = 'crashed',
                 exit_reason = ?1,
                 exited_at = ?2,
                 updated_at = ?3
             WHERE id = ?4
               AND status IN ('starting', 'live')",
            params![exit_reason, now, now, run_id],
        )
        .await?;
    if updated == 0 {
        return Ok(None);
    }
    if let Some(withdrawn) = cairn_db::storage::withdraw_queued_ordinary_admission(
        conn,
        run_id,
        &format!("run settled as stale ({exit_reason})"),
        now,
    )
    .await?
    {
        cairn_attention::push::return_withdrawn_delivery_conn(conn, &withdrawn).await;
    }
    cairn_db::storage::withdraw_queued_call_admission(
        conn,
        run_id,
        &format!("run settled as stale ({exit_reason})"),
        now,
    )
    .await?;

    Ok(Some(
        settle_stranded_turns(conn, run_id, settlement, now).await?,
    ))
}

async fn codex_retry_terminal_for_run(
    conn: &TrackedConnection,
    run_id: &str,
) -> DbResult<Option<CodexRetryTerminal>> {
    let mut rows = conn
        .query("SELECT exit_reason FROM runs WHERE id = ?1", (run_id,))
        .await?;
    let reason = match rows.next().await? {
        Some(row) => row.opt_text(0)?,
        None => None,
    };
    Ok(reason
        .as_deref()
        .and_then(CodexRetryTerminal::from_exit_reason))
}

/// Settle work cut off by a host loss, before signalling a provider on orderly
/// shutdown or while reconciling its stale run on boot. Held calls retain their
/// wait owner; terminal turns, including an operator Stop, are never rewritten.
pub async fn settle_stranded_turns(
    conn: &TrackedConnection,
    run_id: &str,
    settlement: StaleRunSettlement,
    now: i64,
) -> DbResult<Vec<SettledTurn>> {
    let retry_terminal = codex_retry_terminal_for_run(conn, run_id).await?.is_some();
    let mut turn_rows = conn
        .query(
            "SELECT t.id, t.state, t.job_id,
                    COALESCE(j.parent_job_id IS NOT NULL OR j.agent_config_id = 'workflow', 0)
             FROM turns t LEFT JOIN jobs j ON j.id = t.job_id
             WHERE t.run_id = ?1
               AND state IN ('running', 'pending')",
            params![run_id],
        )
        .await?;
    let mut stranded = Vec::new();
    while let Some(row) = turn_rows.next().await? {
        stranded.push((
            row.text(0)?,
            row.text(1)?,
            row.opt_text(2)?,
            row.i64(3)? != 0,
        ));
    }

    let mut settled = Vec::new();
    let retry_end_reason = TurnEndReason::ProviderRetryTerminal.to_string();
    for (turn_id, turn_state, job_id, terminal_child) in stranded {
        let settled_as = |turn_id: String, outcome| SettledTurn {
            job_id: job_id.clone(),
            run_id: Some(run_id.to_string()),
            turn_id,
            outcome,
        };
        // On a host restart, a running turn whose `run` call was held open on
        // its socket owns an active durable row, and that row's reconciler
        // resumes it exactly as it resumes a park. Settle it as the park it
        // becomes (yielded for the wait), never as interrupted, or the boot
        // resume would select it too and the turn would resume twice.
        if !retry_terminal
            && settlement == StaleRunSettlement::HostRestart
            && turn_state == "running"
            && owns_held_call(conn, &turn_id).await?
        {
            conn.execute(
                "UPDATE turns
                 SET state = 'yielded',
                     yield_reason = 'wait',
                     ended_at = ?1,
                     updated_at = ?1
                 WHERE id = ?2 AND state = 'running'",
                params![now, turn_id.as_str()],
            )
            .await?;
            let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                conn,
                &turn_id,
                cairn_db::stored_status::jobs::HeadTurn::Idle,
                now,
            )
            .await?;
            conn.on_commit(cairn_db::admission_hint::evidence_changed);
            settled.push(settled_as(turn_id, SettledTurnOutcome::YieldedForHeldCall));
            continue;
        }
        if (retry_terminal || settlement == StaleRunSettlement::Reaped) && turn_state == "running" {
            // Reaping and terminal retry settlement do not resume held calls.
            // Cancel inline rows here: their former socket cannot answer and
            // a later boot must not use the row to continue this turn.
            let mut cancelled = conn
                .query(
                    "UPDATE agent_waits
                     SET state = 'cancelled', resolved_at = ?2
                     WHERE predecessor_turn_id = ?1
                       AND state = 'pending'
                       AND hold = 'inline'
                     RETURNING job_id, kind",
                    params![turn_id.as_str(), now],
                )
                .await?;
            let mut removed = Vec::new();
            while let Some(row) = cancelled.next().await? {
                removed.push((row.text(0)?, row.opt_text(1)?));
            }
            drop(cancelled);
            for (job, kind) in removed {
                let delta = cairn_db::stored_status::jobs::wait_delta(
                    Some(("pending", kind.as_deref())),
                    Some(("cancelled", kind.as_deref())),
                );
                let _ =
                    cairn_db::stored_status::jobs::add_open_cairn_waits(conn, &job, delta).await?;
            }
        }
        let (target_state, end_reason, outcome) = match (settlement, turn_state.as_str()) {
            (_, state) if retry_terminal => {
                if terminal_child || state == "pending" {
                    (
                        "failed",
                        Some(retry_end_reason.as_str()),
                        SettledTurnOutcome::Failed,
                    )
                } else {
                    (
                        "interrupted",
                        Some(retry_end_reason.as_str()),
                        SettledTurnOutcome::Interrupted,
                    )
                }
            }
            (StaleRunSettlement::HostRestart, "running") => (
                "interrupted",
                Some("host_restart"),
                SettledTurnOutcome::Interrupted,
            ),
            (StaleRunSettlement::HostRestart, "pending") => (
                "cancelled",
                Some("host_restart"),
                SettledTurnOutcome::Cancelled,
            ),
            (StaleRunSettlement::Reaped, "running") => {
                ("interrupted", None, SettledTurnOutcome::Interrupted)
            }
            (StaleRunSettlement::Reaped, "pending") => ("failed", None, SettledTurnOutcome::Failed),
            _ => continue,
        };
        conn.execute(
            "UPDATE turns
             SET state = ?1,
                 end_reason = COALESCE(?2, end_reason),
                 ended_at = ?3,
                 updated_at = ?3
             WHERE id = ?4",
            params![target_state, end_reason, now, turn_id.as_str()],
        )
        .await?;
        {
            use cairn_db::stored_status::notifications as stored;
            let _ =
                stored::turn_state_written(conn, &turn_id, stored::FailureOwner::Operator).await?;
        }
        // Every target state is terminal: the head, if this turn, is idle.
        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
            conn,
            &turn_id,
            cairn_db::stored_status::jobs::HeadTurn::Idle,
            now,
        )
        .await?;
        conn.on_commit(cairn_db::admission_hint::evidence_changed);
        // The sweep never saw the handoff, so it reverts only what it can prove
        // was undelivered: a run that never started cannot have carried the
        // prompt, while a started one may have, and a native resume of its
        // session must not receive the same wake twice.
        if settlement == StaleRunSettlement::HostRestart && turn_state == "pending" {
            match cairn_attention::push::revert_turn_deliveries_conn(
                conn,
                &turn_id,
                cairn_attention::push::TurnDelivery::Unknown,
            )
            .await
            {
                Ok(0) => {}
                Ok(restored) => log::info!(
                    "stale run {run_id}: returned {restored} push(es) from never-started turn {turn_id} to the pending queue"
                ),
                // Losing the revert costs one wake; failing the write would
                // leave the run unsettled.
                Err(error) => log::warn!(
                    "stale run {run_id}: could not return turn {turn_id}'s attention delivery ({error}); that wake will not be redelivered"
                ),
            }
        }
        settled.push(settled_as(turn_id, outcome));
    }
    Ok(settled)
}

/// Whether `turn_id` owns an active durable row for a `run` call held open on
/// its socket (`agent_waits.hold = 'inline'`).
async fn owns_held_call(conn: &TrackedConnection, turn_id: &str) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM agent_waits
             WHERE predecessor_turn_id = ?1
               AND state IN ('pending', 'resolving')
               AND hold = 'inline'
             LIMIT 1",
            params![turn_id],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

/// Map a `runs` row projected by [`RUN_COLUMNS`] into a [`Run`]. Canonical
/// mapper shared by every runs read path; these ordinals are the only place the
/// `runs` projection's column order is interpreted.
pub fn run_from_row(row: &Row) -> DbResult<Run> {
    Ok(Run {
        id: row.text(0)?,
        issue_id: row.opt_text(1)?,
        project_id: row.opt_text(2)?,
        job_id: row.opt_text(3)?,
        status: row
            .opt_text(4)?
            .and_then(|status| status.parse().ok())
            .unwrap_or(RunStatus::Starting),
        session_id: row.opt_text(5)?,
        chat_id: row.opt_text(11)?,
        exit_reason: row.opt_text(12)?,
        error_message: row.opt_text(6)?,
        started_at: row.opt_i64(7)?,
        exited_at: row.opt_i64(8)?,
        created_at: row.i64(9)?,
        updated_at: row.i64(10)?,
        start_mode: row.opt_text(13)?.and_then(|mode| mode.parse().ok()),
    })
}

fn prompt_from_row(row: &Row) -> DbResult<Prompt> {
    let created_at = row.i64(4)?;
    let answered_at = row.opt_i64(5)?;
    let resolution = match row.opt_text(8)? {
        Some(surface) => Some(cairn_db::models::ResolutionReceipt {
            id: row.opt_text(7)?,
            surface,
            provider: row.opt_text(9)?,
            conversation: row.opt_text(10)?,
            actor: row.opt_text(11)?,
            resolved_at: answered_at.unwrap_or(created_at),
        }),
        None => None,
    };
    Ok(Prompt {
        id: row.text(0)?,
        run_id: row.text(1)?,
        questions: row.text(2)?,
        response: row.opt_text(3)?,
        created_at,
        answered_at,
        resolution,
        tool_use_id: row.opt_text(12)?,
    })
}

#[cfg(test)]
mod tests {
    /// A predecessor's server that could not be confirmed stopped keeps its
    /// open row, so its lane stays charged; one that was stopped, and one this
    /// boot started, are handled apart.
    #[tokio::test]
    async fn a_predecessor_server_not_confirmed_stopped_stays_charged() {
        let db = cairn_db::storage::migrated_test_db("pool-server-reconcile.db").await;
        for (id, pid, token) in [
            ("codex-pool-5-0", 100, "t-100"),
            ("codex-pool-5-1", 200, "t-200"),
            ("codex-pool-9-0", 300, "t-300"),
        ] {
            db.execute(
                "INSERT INTO codex_pool_servers(server_id,pool_key,resource_lane,pid,start_token,started_at)
                 VALUES(?1,'k','codex-session-process',?2,?3,1)",
                (id.to_string(), pid, token.to_string()),
            )
            .await
            .unwrap();
        }
        // pid 100 is still its process and will not stop; pid 200 is gone.
        let table = crate::agent_process::orphan::RecordingProcessTable::unable_to_stop(Vec::new())
            .with_start_tokens(vec![(100, "t-100".to_string())]);
        super::reconcile_pool_servers(&db, &table, 9).await.unwrap();
        let mut left: Vec<String> = cairn_db::storage::pool_servers(&db)
            .await
            .unwrap()
            .into_iter()
            .map(|server| server.server_id)
            .collect();
        left.sort();
        assert_eq!(left, ["codex-pool-5-0", "codex-pool-9-0"]);
        assert_eq!(table.stopped(), [100]);
    }

    #[tokio::test]
    async fn reconcile_leaves_a_dedicated_codex_process_alone() {
        let db = cairn_db::storage::migrated_test_db("dedicated-codex-reconcile.db").await;
        db.execute(
            "INSERT INTO codex_pool_servers(server_id,pool_key,resource_lane,pid,start_token,started_at)
             VALUES('codex-pool-5-0','k','codex-session-process',100,'t-100',1)",
            (),
        )
        .await
        .unwrap();
        let dedicated_session_id = "dedicated-codex-session".to_string();
        seed_run(&db, &dedicated_session_id).await;
        let table = crate::agent_process::orphan::RecordingProcessTable::new(vec![
            (100, "codex app-server --listen stdio://".to_string()),
            (4242, "codex app-server --listen stdio://".to_string()),
        ])
        .with_start_tokens(vec![(100, "t-100".to_string()), (4242, "t".to_string())]);

        super::reconcile_pool_servers(&db, &table, 9).await.unwrap();
        let reaped = crate::agent_process::orphan::reap_sessions(
            &table,
            std::slice::from_ref(&dedicated_session_id),
        );

        assert!(reaped.is_empty());
        assert_eq!(
            table.stopped(),
            [100],
            "only the recorded predecessor server"
        );
    }

    use super::*;
    use crate::agent_process::stream::ToolUseInfo;
    use serde_json::json;

    async fn seed_run(db: &LocalDb, session_id: &str) {
        db.write(|conn| {
            let session_id = session_id.to_string();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO runs(id, status, session_id, created_at, updated_at)
                     VALUES ('run-1', 'live', ?1, 1, 1)",
                    params![session_id.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    /// `seed_run`, with the run, its session and the job that owns them wired
    /// together, the shape the job-keyed transcript window resolves.
    async fn seed_job_run(db: &LocalDb, session_id: &str) {
        seed_run(db, session_id).await;
        db.write(|conn| {
            let session_id = session_id.to_string();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                     VALUES ('project-1', 'default', 'p', 'p', '/tmp/p', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id, project_id, status, created_at, updated_at)
                     VALUES ('job-1', 'project-1', 'running', 1, 1)",
                    (),
                )
                .await?;
                conn.execute("UPDATE runs SET job_id = 'job-1' WHERE id = 'run-1'", ())
                    .await?;
                conn.execute(
                    "UPDATE jobs SET current_session_id = ?1 WHERE id = 'job-1'",
                    params![session_id.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    async fn insert_event(
        db: &LocalDb,
        id: &str,
        session_id: &str,
        sequence: i32,
        parent_tool_use_id: Option<&str>,
        event: StoredTranscriptEvent,
    ) {
        let data = serde_json::to_string(&event).unwrap();
        let event_type = event.event_type.clone();
        db.write(|conn| {
            let id = id.to_string();
            let session_id = session_id.to_string();
            let parent_tool_use_id = parent_tool_use_id.map(ToString::to_string);
            let data = data.clone();
            let event_type = event_type.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO events(
                        id, run_id, session_id, sequence, timestamp, event_type, data,
                        parent_tool_use_id, created_at, thinking_tokens
                     ) VALUES (?1, 'run-1', ?2, ?3, ?3, ?4, ?5, ?6, ?3, NULL)",
                    params![
                        id.as_str(),
                        session_id.as_str(),
                        i64::from(sequence),
                        event_type.as_str(),
                        data.as_str(),
                        parent_tool_use_id.as_deref()
                    ],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    fn assistant_event(
        content: Option<&str>,
        thinking: Option<&str>,
        tool_uses: Option<Vec<ToolUseInfo>>,
    ) -> StoredTranscriptEvent {
        StoredTranscriptEvent {
            event_type: "assistant".to_string(),
            session_id: Some("sess-1".to_string()),
            parent_tool_use_id: None,
            content: content.map(ToString::to_string),
            thinking: thinking.map(ToString::to_string),
            tool_name: None,
            tool_input: None,
            tool_uses,
            tool_use_id: None,
            tool_result: None,
            is_error: false,
            thinking_ms: None,
            queued_message_id: None,
            raw: None,
        }
    }

    fn tool_result(tool_use_id: &str) -> StoredTranscriptEvent {
        StoredTranscriptEvent {
            event_type: "tool_result".to_string(),
            session_id: Some("sess-1".to_string()),
            parent_tool_use_id: None,
            content: None,
            thinking: None,
            tool_name: None,
            tool_input: None,
            tool_uses: None,
            tool_use_id: Some(tool_use_id.to_string()),
            tool_result: Some("done".to_string()),
            is_error: false,
            thinking_ms: None,
            queued_message_id: None,
            raw: None,
        }
    }

    #[tokio::test]
    async fn event_read_surfaces_cost_usd() {
        // Metered backends (OpenRouter) write `cost_usd` on the result event;
        // subscription backends leave it NULL. The transcript read path must
        // surface the value where present and `None` where absent.
        let db = cairn_db::storage::migrated_test_db("event-cost-usd.db").await;
        seed_run(&db, "sess-1").await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO events(
                        id, run_id, session_id, sequence, timestamp, event_type, data,
                        created_at, cost_usd
                     ) VALUES
                        ('e-cost', 'run-1', 'sess-1', 1, 1, 'result:success', '{}', 1, 0.0023),
                        ('e-free', 'run-1', 'sess-1', 2, 2, 'assistant', '{}', 2, NULL)",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

        let events = load_events_for_run_with_reader(&mut HistoryReader::new(&db), "run-1")
            .await
            .unwrap();
        let cost = events
            .iter()
            .find(|e| e.id == "e-cost")
            .expect("cost event");
        let free = events
            .iter()
            .find(|e| e.id == "e-free")
            .expect("free event");
        assert_eq!(cost.cost_usd, Some(0.0023));
        assert_eq!(free.cost_usd, None);
    }

    /// The last-event digest of a session whose only event is one pending call.
    async fn pending_tool_digest(
        db_name: &str,
        name: &str,
        input: serde_json::Value,
    ) -> LastEventDigest {
        let db = cairn_db::storage::migrated_test_db(db_name).await;
        seed_run(&db, "sess-1").await;
        insert_event(
            &db,
            "event-1",
            "sess-1",
            1,
            None,
            assistant_event(
                None,
                None,
                Some(vec![ToolUseInfo {
                    id: "tool-1".to_string(),
                    name: name.to_string(),
                    input,
                }]),
            ),
        )
        .await;
        load_last_event_for_session(&db, "sess-1")
            .await
            .unwrap()
            .expect("digest")
    }

    #[tokio::test]
    async fn last_event_for_session_returns_pending_tool() {
        let digest = pending_tool_digest(
            "last-event-pending-tool.db",
            "mcp__cairn__read",
            json!({"paths": ["file:src/lib.rs"]}),
        )
        .await;
        assert_eq!(digest.kind, "tool");
        assert_eq!(digest.content, "file:src/lib.rs");
        assert_eq!(digest.tool_name.as_deref(), Some("mcp__cairn__read"));
        assert!(digest.is_pending);
    }

    #[tokio::test]
    async fn pending_batch_read_names_its_first_path_and_counts_the_rest() {
        let digest = pending_tool_digest(
            "last-event-pending-batch-read.db",
            "mcp__cairn__read",
            json!({"paths": ["cairn://p/cairn/7558/1/coordinator/board", "file:src/lib.rs"]}),
        )
        .await;
        assert_eq!(
            digest.content,
            "cairn://p/cairn/7558/1/coordinator/board +1"
        );
    }

    #[tokio::test]
    async fn pending_run_reads_as_its_item_description() {
        let digest = pending_tool_digest(
            "last-event-pending-run.db",
            "mcp__cairn__run",
            json!({"commands": [{
                "command": "bun run test:frontend src/hooks",
                "description": "run the hooks tests",
            }]}),
        )
        .await;
        assert_eq!(digest.content, "run the hooks tests");
    }

    #[tokio::test]
    async fn pending_tool_without_strings_has_empty_content_not_its_name() {
        let digest = pending_tool_digest(
            "last-event-pending-unknown.db",
            "mcp__other__frobnicate",
            json!({"count": 3, "items": [1, 2]}),
        )
        .await;
        assert_eq!(digest.content, "");
        assert_eq!(digest.tool_name.as_deref(), Some("mcp__other__frobnicate"));
    }

    #[tokio::test]
    async fn last_event_for_session_prefers_message_after_completed_tool() {
        let db = cairn_db::storage::migrated_test_db("last-event-message.db").await;
        seed_run(&db, "sess-1").await;
        insert_event(
            &db,
            "event-1",
            "sess-1",
            1,
            None,
            assistant_event(
                None,
                None,
                Some(vec![ToolUseInfo {
                    id: "tool-1".to_string(),
                    name: "read".to_string(),
                    input: json!({}),
                }]),
            ),
        )
        .await;
        insert_event(&db, "event-2", "sess-1", 2, None, tool_result("tool-1")).await;
        insert_event(
            &db,
            "event-3",
            "sess-1",
            3,
            None,
            assistant_event(Some("all done"), None, None),
        )
        .await;

        let digest = load_last_event_for_session(&db, "sess-1")
            .await
            .unwrap()
            .expect("digest");
        assert_eq!(digest.kind, "message");
        assert_eq!(digest.content, "all done");
        assert!(!digest.is_pending);
    }

    #[tokio::test]
    async fn last_event_for_session_handles_empty_and_parent_tagged_task_events() {
        let db = cairn_db::storage::migrated_test_db("last-event-empty.db").await;
        seed_run(&db, "sess-1").await;
        assert!(load_last_event_for_session(&db, "sess-1")
            .await
            .unwrap()
            .is_none());

        insert_event(
            &db,
            "event-1",
            "sess-1",
            1,
            Some("parent-tool"),
            assistant_event(Some("child task work"), None, None),
        )
        .await;
        let digest = load_last_event_for_session(&db, "sess-1")
            .await
            .unwrap()
            .expect("parent-tagged task event should count within its own session");
        assert_eq!(digest.kind, "message");
        assert_eq!(digest.content, "child task work");
    }

    /// Rewrite an event to the zstd archival shape the teardown writer produces:
    /// a valid-but-empty stub in `data`, the compressed original in `data_blob`.
    async fn archive_event_zstd(db: &LocalDb, id: &str, original: &str) {
        let blob = cairn_db::storage::compress(original.as_bytes()).unwrap();
        let id = id.to_string();
        db.write(move |conn| {
            let id = id.clone();
            let blob = blob.clone();
            Box::pin(async move {
                conn.execute(
                    "UPDATE events SET storage_mode = 'zstd',
                         data = '{\"eventType\":\"assistant\",\"archived\":\"zstd\"}',
                         data_blob = ?1, codec = 'zstd_v1'
                     WHERE id = ?2",
                    params![blob, id.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    /// A tail page: archived assistant events must come back with their
    /// original `data` reconstructed, not the empty zstd stub. The stub parses
    /// as valid JSON, so the chat UI silently renders it as an empty (invisible)
    /// assistant turn — exactly the "assistant events vanished" symptom — when
    /// reconstruction is skipped.
    #[tokio::test]
    async fn transcript_tail_reconstructs_archived_events() {
        let db = cairn_db::storage::migrated_test_db("session-delta-archived.db").await;
        seed_job_run(&db, "sess-1").await;
        let original =
            serde_json::to_string(&assistant_event(Some("hello world"), None, None)).unwrap();
        insert_event(
            &db,
            "event-1",
            "sess-1",
            1,
            None,
            assistant_event(Some("hello world"), None, None),
        )
        .await;
        archive_event_zstd(&db, "event-1", &original).await;

        let events = list_job_transcript_window(
            &db,
            "job-1",
            TranscriptWindow::Tail {
                limit: TRANSCRIPT_PAGE_LIMIT,
            },
        )
        .await
        .unwrap()
        .events;
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].data, original,
            "archived event must reconstruct to its original data, got the stub"
        );
        assert!(events[0].data.contains("hello world"));
    }

    /// Follow-up delta (cursor set): the loader appends `rowid` to EVENT_COLUMNS
    /// and must read it at the correct trailing index. The archival columns
    /// pushed the real index out, so a stale index read a TEXT column as i64 and
    /// failed the whole delta query — freezing the transcript at its last
    /// successful load.
    #[tokio::test]
    async fn session_delta_followup_succeeds_with_archival_columns() {
        let db = cairn_db::storage::migrated_test_db("session-delta-followup.db").await;
        seed_run(&db, "sess-1").await;
        insert_event(
            &db,
            "event-1",
            "sess-1",
            1,
            None,
            assistant_event(Some("first"), None, None),
        )
        .await;
        let cursor =
            max_event_rowid_for_lineage(&mut HistoryReader::new(&db), &["sess-1".to_string()])
                .await
                .unwrap()
                .expect("the lineage has a newest event");

        insert_event(
            &db,
            "event-2",
            "sess-1",
            2,
            None,
            assistant_event(Some("second"), None, None),
        )
        .await;

        let (delta, next) =
            load_session_events_after(&mut HistoryReader::new(&db), "sess-1", cursor)
                .await
                .expect("delta query must not error on archival columns");
        assert_eq!(delta.len(), 1, "delta returns only the new event");
        assert_eq!(delta[0].id, "event-2");
        assert!(next.unwrap() > cursor, "cursor advances past the new event");
    }

    #[tokio::test]
    async fn last_event_for_session_reads_bounded_tail() {
        let db = cairn_db::storage::migrated_test_db("last-event-tail.db").await;
        seed_run(&db, "sess-1").await;
        for sequence in 1..=70 {
            insert_event(
                &db,
                &format!("event-{sequence}"),
                "sess-1",
                sequence,
                None,
                assistant_event(Some(&format!("message {sequence}")), None, None),
            )
            .await;
        }

        let digest = load_last_event_for_session(&db, "sess-1")
            .await
            .unwrap()
            .expect("digest");
        assert_eq!(digest.kind, "message");
        assert_eq!(digest.content, "message 70");
    }

    fn read_assistant(tool_use_id: &str, path: &str) -> StoredTranscriptEvent {
        assistant_event(
            None,
            None,
            Some(vec![ToolUseInfo {
                id: tool_use_id.to_string(),
                name: "mcp__cairn__read".to_string(),
                input: json!({ "paths": [path] }),
            }]),
        )
    }

    fn result_with_body(tool_use_id: &str, body: &str) -> StoredTranscriptEvent {
        let mut event = tool_result(tool_use_id);
        event.tool_result = Some(body.to_string());
        event
    }

    #[tokio::test]
    async fn lean_projection_strips_read_body_and_attaches_segments() {
        let db = cairn_db::storage::migrated_test_db("lean-projection-strip.db").await;
        seed_run(&db, "sess-1").await;
        insert_event(
            &db,
            "a1",
            "sess-1",
            1,
            None,
            read_assistant("t1", "file:a.rs"),
        )
        .await;
        insert_event(
            &db,
            "r1",
            "sess-1",
            2,
            None,
            result_with_body("t1", "=== file:a.rs ===\nfn main() { println!(\"hi\"); }"),
        )
        .await;
        // A non-read result must be left untouched.
        insert_event(
            &db,
            "a2",
            "sess-1",
            3,
            None,
            assistant_event(
                None,
                None,
                Some(vec![ToolUseInfo {
                    id: "t2".to_string(),
                    name: "mcp__cairn__run".to_string(),
                    input: json!({}),
                }]),
            ),
        )
        .await;
        insert_event(
            &db,
            "r2",
            "sess-1",
            4,
            None,
            result_with_body("t2", "ran ok"),
        )
        .await;

        let (mut events, _) = load_events_for_session(&db, "sess-1".to_string())
            .await
            .unwrap();
        apply_lean_read_projection(&db, &mut HistoryReader::new(&db), &mut events)
            .await
            .unwrap();

        let read_event = events.iter().find(|e| e.id == "r1").expect("read result");
        let segments = read_event
            .read_segments
            .as_ref()
            .expect("read result carries segments");
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].target, "file:a.rs");
        assert!(segments[0].tokens > 0);
        let read_data: serde_json::Value = serde_json::from_str(&read_event.data).unwrap();
        assert!(
            read_data
                .get("toolResult")
                .map(|v| v.is_null())
                .unwrap_or(true),
            "read body must be stripped from the projected data"
        );

        let run_event = events.iter().find(|e| e.id == "r2").expect("run result");
        assert!(run_event.read_segments.is_none());
        let run_data: serde_json::Value = serde_json::from_str(&run_event.data).unwrap();
        assert_eq!(
            run_data.get("toolResult").and_then(|v| v.as_str()),
            Some("ran ok"),
            "non-read result bodies must flow through untouched"
        );
    }

    async fn insert_turn(db: &LocalDb, turn_id: &str, sequence: i64) {
        db.execute(
            "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
             VALUES (?1, 'sess-1', 'run-1', 'job-1', ?2, 'complete', 1, 1)",
            params![turn_id, sequence],
        )
        .await
        .unwrap();
    }

    async fn insert_turn_event(db: &LocalDb, id: &str, sequence: i64, turn_id: &str) {
        db.execute(
            "INSERT INTO events(
                id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at
             ) VALUES (?1, 'run-1', 'sess-1', ?2, ?3, ?3, 'assistant', '{\"eventType\":\"assistant\"}', ?3)",
            params![id, turn_id, sequence],
        )
        .await
        .unwrap();
    }

    fn window_ids(window: &JobTranscriptWindow) -> Vec<&str> {
        window
            .events
            .iter()
            .map(|event| event.id.as_str())
            .collect()
    }

    async fn page(db: &LocalDb, window: TranscriptWindow) -> JobTranscriptWindow {
        list_job_transcript_window(db, "job-1", window)
            .await
            .unwrap()
    }

    /// A page boundary snaps back to the start of the turn it would split, but
    /// never past twice the requested size, and the backward cursor walks on
    /// from wherever the page actually ended.
    #[tokio::test]
    async fn transcript_page_snaps_to_turn_start_within_twice_the_limit() {
        let db = cairn_db::storage::migrated_test_db("transcript-turn-snap.db").await;
        seed_job_run(&db, "sess-1").await;
        insert_turn(&db, "turn-a", 1).await;
        insert_turn(&db, "turn-b", 2).await;
        for sequence in 1..=2 {
            insert_turn_event(&db, &format!("e{sequence}"), sequence, "turn-a").await;
        }
        for sequence in 3..=8 {
            insert_turn_event(&db, &format!("e{sequence}"), sequence, "turn-b").await;
        }

        // The newest two split turn-b (3..=8); the snap reaches back for its
        // start but stops at 2 x 2 events.
        let tail = page(&db, TranscriptWindow::Tail { limit: 2 }).await;
        assert_eq!(window_ids(&tail), vec!["e5", "e6", "e7", "e8"]);
        assert_eq!(
            tail.older,
            Some(TranscriptPosition {
                run_seq: 1,
                sequence: 5
            })
        );
        assert_eq!(tail.run_ordinals.get("run-1"), Some(&1));

        // The next page lands exactly on turn-b's start, so there is nothing
        // to snap.
        let older = page(
            &db,
            TranscriptWindow::Before {
                position: tail.older.unwrap(),
                limit: 2,
            },
        )
        .await;
        assert_eq!(window_ids(&older), vec!["e3", "e4"]);
        assert_eq!(
            older.last_rowid, None,
            "an older page leaves the forward cursor"
        );

        let oldest = page(
            &db,
            TranscriptWindow::Before {
                position: older.older.unwrap(),
                limit: 2,
            },
        )
        .await;
        assert_eq!(window_ids(&oldest), vec!["e1", "e2"]);

        // A full page cannot know it was the last; the one after it says so.
        let past_head = page(
            &db,
            TranscriptWindow::Before {
                position: oldest.older.unwrap(),
                limit: 2,
            },
        )
        .await;
        assert!(past_head.events.is_empty());
        assert_eq!(past_head.older, None);

        // A page whose turn starts within reach takes the whole turn.
        let whole = page(&db, TranscriptWindow::Tail { limit: 5 }).await;
        assert_eq!(window_ids(&whole), vec!["e3", "e4", "e5", "e6", "e7", "e8"]);
    }

    async fn insert_row(
        db: &LocalDb,
        id: &str,
        run: &str,
        session: &str,
        sequence: i64,
        data: &str,
    ) {
        let event_type: String = serde_json::from_str::<serde_json::Value>(data).unwrap()
            ["eventType"]
            .as_str()
            .unwrap()
            .to_string();
        db.execute(
            "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
             VALUES (?1, ?2, ?3, ?4, ?4, ?5, ?6, ?4)",
            params![id, run, session, sequence, event_type.as_str(), data],
        )
        .await
        .unwrap();
    }

    fn message(event_type: &str, content: &str) -> String {
        json!({"eventType": event_type, "content": content}).to_string()
    }

    /// sess-1/run-1: A, its answer, a bundled carrier B whose second item is the
    /// edited message, and B's answer. The replacement session sess-2 (a
    /// rotation of sess-1) holds the correction C and its answer in run-2.
    async fn seed_replacement_lineage(db: &LocalDb) {
        seed_job_run(db, "sess-1").await;
        db.execute_script(
            "INSERT INTO sessions(id,job_id,status,created_at,updated_at) VALUES ('sess-1','job-1','closed',1,1);
             INSERT INTO sessions(id,job_id,status,parent_session_id,created_at,updated_at)
             VALUES ('sess-2','job-1','open','sess-1',2,2);
             UPDATE sessions SET replaced_by_id = 'sess-2' WHERE id = 'sess-1';
             INSERT INTO runs(id,job_id,status,session_id,created_at,updated_at)
             VALUES ('run-2','job-1','live','sess-2',2,2);
             UPDATE jobs SET current_session_id = 'sess-2' WHERE id = 'job-1';",
        )
        .await
        .unwrap();
    }

    async fn seed_replaced_history(db: &LocalDb) {
        seed_replacement_lineage(db).await;
        let carrier = json!({
            "eventType": "attention:briefing",
            "content": "two messages",
            "raw": {
                "delivery_items": [
                    {"event_type": "user", "content": "kept first"},
                    {"event_type": "user", "content": "typo"}
                ],
                "attention_push_ids": ["p1", "p2"]
            }
        })
        .to_string();
        insert_row(db, "A", "run-1", "sess-1", 1, &message("user", "A")).await;
        insert_row(
            db,
            "A-ans",
            "run-1",
            "sess-1",
            2,
            &message("assistant", "a"),
        )
        .await;
        insert_row(db, "B", "run-1", "sess-1", 3, &carrier).await;
        insert_row(
            db,
            "B-ans",
            "run-1",
            "sess-1",
            4,
            &message("assistant", "b"),
        )
        .await;
        insert_row(db, "C", "run-2", "sess-2", 1, &message("user", "fixed")).await;
        insert_row(
            db,
            "C-ans",
            "run-2",
            "sess-2",
            2,
            &message("assistant", "c"),
        )
        .await;
    }

    async fn seed_inverted_opening_replacement(db: &LocalDb) {
        seed_replacement_lineage(db).await;
        insert_row(
            db,
            "boundary",
            "run-1",
            "sess-1",
            0,
            &message("system:session_boundary", ""),
        )
        .await;
        insert_row(
            db,
            "seed",
            "run-1",
            "sess-1",
            1,
            &message("user:seed", "retained"),
        )
        .await;
        insert_row(
            db,
            "original",
            "run-1",
            "sess-1",
            2,
            &message("user", "typo"),
        )
        .await;
        insert_row(
            db,
            "correction",
            "run-2",
            "sess-2",
            0,
            &message("user", "fixed"),
        )
        .await;
        db.execute_script(
            "UPDATE events SET timestamp = 4, created_at = 4 WHERE id = 'boundary';
             INSERT INTO message_replacements
             (id,job_id,idempotency_key,request_payload,expected_history_revision,send_generation,
              target_delivery_id,target_revision,captured_turn_id,old_session_id,replacement_payload,
              cut_event_id,cut_item_ordinal,abandoned_event_ids,continuation,stage,new_session_id,
              new_turn_id,new_run_id,replacement_event_id,installed_revision,created_at)
             VALUES ('op-1','job-1','key','{}',0,0,'delivery',0,'turn','sess-1','{}',
                     'original',0,'[\"original\"]','{}','installed','sess-2','turn-2',
                     'run-2','correction',1,5);"
        ).await.unwrap();
    }

    #[tokio::test]
    async fn an_inverted_opening_boundary_stays_visible_in_every_history_reader() {
        use cairn_db::storage::events::job_history::{load_job_history, HistoryMode};

        let db = cairn_db::storage::migrated_test_db("transcript-inverted-opening.db").await;
        seed_inverted_opening_replacement(&db).await;
        let mut request = TranscriptWindow::Tail { limit: 1 };
        let mut pane_ids = Vec::new();
        loop {
            let window = page(&db, request).await;
            assert_eq!(window.history_revision, 1);
            assert_eq!(window.history_notice, None);
            pane_ids.extend(window.events.into_iter().rev().map(|event| event.id));
            let Some(position) = window.older else { break };
            request = TranscriptWindow::Before { position, limit: 1 };
        }
        pane_ids.reverse();
        assert_eq!(pane_ids, ["boundary", "seed", "correction"]);
        assert_eq!(
            locate_job_event(&db, "job-1", "correction").await.unwrap(),
            Some(position(1, 2))
        );
        assert_eq!(
            locate_job_event(&db, "job-1", "original").await.unwrap(),
            None
        );

        let full = load_job_history(&db, "job-1", HistoryMode::Active)
            .await
            .unwrap();
        let mut full_ids: Vec<_> = full.into_iter().map(|event| event.id).collect();
        assert_eq!(full_ids, ["seed", "correction", "boundary"]);
        pane_ids.sort_unstable();
        full_ids.sort_unstable();
        assert_eq!(pane_ids, full_ids);
    }

    async fn install_replacement(db: &LocalDb, cut_item_ordinal: i64, corrected: &str) {
        install_replacement_with(db, cut_item_ordinal, corrected, r#"["A-ans","B","B-ans"]"#).await;
    }

    async fn install_replacement_with(
        db: &LocalDb,
        cut_item_ordinal: i64,
        corrected: &str,
        suffix: &str,
    ) {
        db.execute(
            "INSERT INTO message_replacements
             (id,job_id,idempotency_key,request_payload,expected_history_revision,send_generation,
              target_delivery_id,target_revision,captured_turn_id,old_session_id,replacement_payload,
              cut_event_id,cut_item_ordinal,abandoned_event_ids,continuation,stage,new_session_id,
              new_turn_id,new_run_id,replacement_event_id,installed_revision,created_at,
              context_cut_event_id,effects_notice)
             VALUES ('op-1','job-1','key','{}',0,0,'delivery',0,'turn','sess-1','{}',
                     'B',?1,?3,'{}','installed','sess-2','turn-2',
                     'run-2',?2,1,3,'A-ans','EFFECTS_NOTICE')",
            params![cut_item_ordinal, corrected, suffix],
        )
        .await
        .unwrap();
    }

    fn position(run_seq: i64, sequence: i64) -> TranscriptPosition {
        TranscriptPosition { run_seq, sequence }
    }

    /// An installed replacement rewrites every window, not only the page that
    /// holds the cut: the correction stored in the newest run is shown at the
    /// original slot after the carrier items it kept, the abandoned suffix and a
    /// late completion of its run are gone, the revision moves, and a walk of
    /// one-row pages stitches to exactly the canonical full-history projection.
    #[tokio::test]
    async fn a_replacement_rewrites_every_window_at_its_revision() {
        let db = cairn_db::storage::migrated_test_db("transcript-active-history.db").await;
        seed_replaced_history(&db).await;
        let before = page(&db, TranscriptWindow::Tail { limit: 500 }).await;
        assert_eq!(before.history_revision, 0);
        assert!(window_ids(&before).contains(&"B"));
        assert!(before.logical_positions.is_empty());

        install_replacement(&db, 1, "C").await;
        insert_row(
            &db,
            "B-late",
            "run-1",
            "sess-1",
            5,
            &message("tool_result", "late"),
        )
        .await;
        // A-ans may hold text from both sides of the edited delivery, so the
        // context boundary abandons it whole; the effects notice precedes C.
        let active = vec!["A", "B:item:0", "op-1:effects", "C", "C-ans"];

        let tail = page(&db, TranscriptWindow::Tail { limit: 500 }).await;
        assert_eq!(tail.history_revision, 1);
        assert_eq!(window_ids(&tail), active);
        let slot = |item| LogicalPosition {
            run_seq: 1,
            sequence: 3,
            item,
        };
        assert_eq!(tail.logical_positions.len(), 3);
        assert_eq!(tail.logical_positions["op-1:effects"], slot(1));
        let notice = tail
            .events
            .iter()
            .find(|event| event.id == "op-1:effects")
            .unwrap();
        assert_eq!(notice.event_type, "system:message");
        assert!(notice.data.contains("EFFECTS_NOTICE"));
        assert_eq!(tail.logical_positions["B:item:0"], slot(0));
        assert_eq!(tail.logical_positions["C"], slot(2));
        let corrected = tail.events.iter().find(|event| event.id == "C").unwrap();
        assert_eq!(
            (corrected.run_id.as_str(), corrected.sequence),
            ("run-2", 1)
        );
        assert!(tail.events[1].data.contains("kept first"));

        let canonical = cairn_db::storage::events::job_history::load_job_history(
            &db,
            "job-1",
            cairn_db::storage::message_replacements::HistoryMode::Active,
        )
        .await
        .unwrap();
        let canonical: Vec<&str> = canonical.iter().map(|event| event.id.as_str()).collect();
        assert_eq!(canonical, active);

        let newest = page(&db, TranscriptWindow::Tail { limit: 1 }).await;
        let mut stitched: Vec<String> = window_ids(&newest)
            .iter()
            .map(|id| id.to_string())
            .collect();
        let mut older = newest.older;
        while let Some(position) = older {
            let window = page(&db, TranscriptWindow::Before { position, limit: 1 }).await;
            assert_eq!(window.history_revision, 1);
            let mut ids: Vec<String> = window_ids(&window)
                .iter()
                .map(|id| id.to_string())
                .collect();
            ids.append(&mut stitched);
            stitched = ids;
            older = window.older;
        }
        assert_eq!(stitched, active);

        for (event, expected) in [
            ("A", Some(position(1, 1))),
            ("B:item:0", Some(position(1, 3))),
            ("op-1:effects", Some(position(1, 3))),
            ("A-ans", None),
            ("C", Some(position(1, 3))),
            ("C-ans", Some(position(2, 2))),
            ("B", None),
            ("B-ans", None),
            ("B-late", None),
        ] {
            assert_eq!(
                locate_job_event(&db, "job-1", event).await.unwrap(),
                expected,
                "{event}"
            );
        }

        let delta = page(&db, TranscriptWindow::After { rowid: 0 }).await;
        assert_eq!(delta.history_revision, 1);
        assert_eq!(window_ids(&delta), vec!["C", "C-ans"]);
        assert_eq!(delta.logical_positions["C"], slot(2));
    }

    /// A journal the job's rows refute never hides anything silently and never
    /// makes the transcript unreadable: every window shows physical history at
    /// the installed revision, and says so. One case names a correction that
    /// was never stored; the other abandons a row before its context boundary,
    /// as an edit after an opening session boundary stamped late once did.
    #[tokio::test]
    async fn a_refuted_journal_shows_physical_history_with_a_notice() {
        for (case, corrected, suffix) in [
            (
                "absent-correction",
                "never-written",
                r#"["A-ans","B","B-ans"]"#,
            ),
            ("before-context", "C", r#"["A","A-ans","B","B-ans"]"#),
        ] {
            let db =
                cairn_db::storage::migrated_test_db(&format!("transcript-refuted-{case}.db")).await;
            seed_replaced_history(&db).await;
            let before = page(&db, TranscriptWindow::Tail { limit: 500 }).await;
            assert_eq!(before.history_notice, None, "{case}");
            let physical: Vec<String> = window_ids(&before)
                .iter()
                .map(|id| id.to_string())
                .collect();

            install_replacement_with(&db, 1, corrected, suffix).await;
            let tail = page(&db, TranscriptWindow::Tail { limit: 500 }).await;
            assert_eq!(window_ids(&tail), physical, "{case}");
            assert_eq!(tail.history_revision, 1, "{case}");
            assert_eq!(
                tail.history_notice.as_deref(),
                Some(HISTORY_FALLBACK_NOTICE),
                "{case}"
            );
            assert!(tail.logical_positions.is_empty(), "{case}");

            let older = page(
                &db,
                TranscriptWindow::Before {
                    position: position(2, 1),
                    limit: 500,
                },
            )
            .await;
            assert_eq!(older.history_revision, 1, "{case}");
            assert!(older.history_notice.is_some(), "{case}");
            assert_eq!(
                window_ids(&older),
                vec!["A", "A-ans", "B", "B-ans"],
                "{case}"
            );

            let delta = page(&db, TranscriptWindow::After { rowid: 0 }).await;
            assert_eq!(delta.history_revision, 1, "{case}");
            assert_eq!(window_ids(&delta), vec!["C", "C-ans"], "{case}");

            for (event, expected) in [("A", position(1, 1)), ("B", position(1, 3))] {
                assert_eq!(
                    locate_job_event(&db, "job-1", event).await.unwrap(),
                    Some(expected),
                    "{case} {event}"
                );
            }
        }
    }

    /// A journal that cannot be read is a failed read, not a refuted journal:
    /// the transcript errors rather than silently showing unedited history.
    #[tokio::test]
    async fn an_unreadable_journal_still_fails_the_read() {
        let db = cairn_db::storage::migrated_test_db("transcript-unreadable-journal.db").await;
        seed_replaced_history(&db).await;
        install_replacement_with(&db, 1, "C", "not a suffix").await;
        assert!(
            list_job_transcript_window(&db, "job-1", TranscriptWindow::Tail { limit: 500 })
                .await
                .is_err()
        );
        assert!(locate_job_event(&db, "job-1", "A").await.is_err());
    }

    /// The bodies the transcript list never renders are withheld from every
    /// list page — archived or not — and come back whole through the
    /// single-event fetch.
    #[tokio::test]
    async fn transcript_window_withholds_unrendered_bodies() {
        let db = Arc::new(cairn_db::storage::migrated_test_db("transcript-withhold.db").await);
        seed_job_run(&db, "sess-1").await;
        let typed = |event_type: &str, content: &str| {
            let mut event = assistant_event(Some(content), None, None);
            event.event_type = event_type.to_string();
            event
        };
        insert_event(
            &db,
            "seed",
            "sess-1",
            1,
            None,
            typed("user:seed", "PRIOR DIGEST"),
        )
        .await;
        insert_event(
            &db,
            "init",
            "sess-1",
            2,
            None,
            typed("system:init", "init body"),
        )
        .await;
        insert_event(
            &db,
            "status",
            "sess-1",
            3,
            None,
            typed("system:status", "status body"),
        )
        .await;
        insert_event(&db, "asst", "sess-1", 4, None, typed("assistant", "hello")).await;
        insert_event(
            &db,
            "res",
            "sess-1",
            5,
            None,
            typed("result:success", "final"),
        )
        .await;
        let seed_original = serde_json::to_string(&typed("user:seed", "PRIOR DIGEST")).unwrap();
        archive_event_zstd(&db, "seed", &seed_original).await;

        let tail = page(
            &db,
            TranscriptWindow::Tail {
                limit: TRANSCRIPT_PAGE_LIMIT,
            },
        )
        .await;
        assert_eq!(
            window_ids(&tail),
            vec!["seed", "init", "status", "asst", "res"]
        );
        for event in &tail.events {
            let data: serde_json::Value = serde_json::from_str(&event.data).unwrap();
            assert_eq!(data["eventType"], event.event_type.as_str());
            if event.id == "asst" {
                assert_eq!(data["content"], "hello");
                assert!(data.get("bodyWithheld").is_none());
            } else {
                assert_eq!(data["bodyWithheld"], true, "{} keeps its body", event.id);
                assert!(data.get("content").is_none(), "{} keeps its body", event.id);
                assert_eq!(data["sessionId"], "sess-1");
                assert!(event.storage_mode.is_none() && event.data_blob.is_none());
            }
        }

        let seed = load_event_by_id(db.clone(), "run-1", "seed")
            .unwrap()
            .unwrap();
        assert_eq!(
            seed.data, seed_original,
            "the detail fetch restores the archived body"
        );
        let result = load_event_by_id(db, "run-1", "res").unwrap().unwrap();
        assert!(result.data.contains("final"));
    }

    /// Every app read of the fixture execution, rendered with all its fields: the
    /// full window walk (tail, then older pages to the head, then a delta), the
    /// lineage, run and turn lists, the digest, the detail fetch, and a position
    /// lookup.
    async fn every_app_read(db: &Arc<LocalDb>) -> Vec<String> {
        let mut reads = Vec::new();
        let tail = page(db, TranscriptWindow::Tail { limit: 2 }).await;
        reads.push(format!(
            "tail {:?} {:?} {:?}",
            tail.events, tail.last_rowid, tail.older
        ));
        let mut older = tail.older;
        while let Some(position) = older {
            let window = page(db, TranscriptWindow::Before { position, limit: 2 }).await;
            reads.push(format!("before {:?} {:?}", window.events, window.older));
            older = window.older;
        }
        let delta = page(db, TranscriptWindow::After { rowid: 0 }).await;
        reads.push(format!("after {:?} {:?}", delta.events, delta.last_rowid));

        reads.push(format!(
            "session {:?}",
            list_events_for_session(db.clone(), "sess-2").unwrap()
        ));
        reads.push(format!(
            "after count {:?}",
            list_events_for_session_after_count(db.clone(), "sess-2", 1).unwrap()
        ));
        reads.push(format!(
            "run {:?}",
            list_events(db.clone(), "run-1").unwrap()
        ));
        reads.push(format!(
            "limited {:?}",
            list_events_limited(db.clone(), "run-1", 2, 1).unwrap()
        ));
        reads.push(format!(
            "turn {:?}",
            list_events_for_turn(db.clone(), "turn-1").unwrap()
        ));
        reads.push(format!(
            "digest {:?}",
            last_event_for_session(db.clone(), "sess-1")
                .unwrap()
                .map(|digest| serde_json::to_string(&digest).unwrap())
        ));
        reads
    }

    #[tokio::test]
    async fn cached_prefix_and_limited_reads_do_not_fetch_archived_prefix_bodies() {
        use cairn_db::storage::history_pack::testing::{seed_fixture_execution, ReadCountingStore};
        let db = cairn_db::storage::migrated_test_db("app-prefix-work").await;
        let events = seed_fixture_execution(&db, "app-prefix-work").await;
        db.execute_script(
            "WITH RECURSIVE seq(n) AS (
                 SELECT 7 UNION ALL SELECT n + 1 FROM seq WHERE n < 1030
             )
             INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type,
                                data, created_at, storage_mode)
             SELECT 'cached-prefix-' || n, 'run-1', 'sess-1', n, 14, 'system:prompt',
                    '{\"eventType\":\"system:prompt\",\"archived\":\"system_prompt\",\"segments\":[{\"hash\":\"0000000000000000000000000000000000000000000000000000000000000000\",\"kind\":\"base\"}]}',
                    14, 'gitcoord' FROM seq"
        ).await.unwrap();
        // Reopen the migrated file without the test helper's store, then wrap
        // that same store to observe actual reconstruction fetches.
        let path = db.path().to_path_buf();
        let store = db.content_store().unwrap().clone();
        drop(db);
        let db = LocalDb::open(path).await.unwrap();
        let store = Arc::new(ReadCountingStore::new(store));
        assert!(db.set_private_content_store(store.clone()).is_ok());

        let start = read_cost(&db);
        let limited = load_events_limited(&db, "run-1".to_string(), 1, 0)
            .await
            .unwrap();
        assert_eq!(limited.len(), 1);
        assert_eq!(limited[0].id, events.plain);
        assert_read_cost(&db, start, 1, 0, "limited hot slice");
        assert_eq!(
            store.reads(),
            0,
            "a one-row slice does not reconstruct later rows"
        );
        let start = read_cost(&db);
        let suffix = load_events_for_session_after_count(&db, "sess-2".to_string(), 1030)
            .await
            .unwrap();
        assert_eq!(suffix.len(), 2);
        assert_eq!(suffix[0].id, events.second_run);
        assert_read_cost(
            &db,
            start,
            3,
            0,
            "lineage context plus one suffix statement",
        );
        assert_eq!(store.reads(), 0, "cached runs are not reconstructed");
        let start = read_cost(&db);
        assert!(
            load_events_for_session_after_count(&db, "sess-2".to_string(), 1032)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store.reads(),
            0,
            "an up-to-date skyline fetches no archived bodies"
        );
        assert_read_cost(
            &db,
            start,
            3,
            0,
            "lineage context plus one empty suffix statement",
        );

        let sessions = vec!["sess-1".to_string(), "sess-2".to_string()];
        let reader = HistoryReader::new(&db);
        for (offset, expected) in [(1030, 2), (1032, 0)] {
            let start = read_cost(&db);
            let suffix = reader
                .hot_sessions_after_count(&sessions, offset)
                .await
                .unwrap();
            let suffix = suffix.expect("all sources remain hot");
            assert_eq!(suffix.rows.len(), expected);
            assert_read_cost(&db, start, 1, 0, "canonical suffix data read");
            assert_eq!(store.reads(), 0, "cached prefix is never reconstructed");
        }

        // This fixture really would fetch an archived segment if reconstructed.
        let _ = load_events_limited(&db, "run-1".to_string(), -1, 0)
            .await
            .unwrap();
        assert!(store.reads() > 0);
    }

    #[tokio::test]
    async fn cached_prefix_hot_selector_keeps_lineage_and_unknown_run_order() {
        let (db, _) = parity_db("app-prefix-order").await;
        db.execute_script(
            "INSERT INTO runs(id, session_id, status, created_at, updated_at)
               VALUES('unknown-a',NULL,'exited',1,1),('unknown-b',NULL,'exited',1,1);
             INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
               VALUES('unknown-newer-session','unknown-a','sess-2',1,1,'assistant:message','{}',1),
                     ('unknown-older-session','unknown-b','sess-1',1,1,'assistant:message','{}',1)"
        ).await.unwrap();
        let expected = load_events_for_session(&db, "sess-2".to_string())
            .await
            .unwrap()
            .0;
        let expected: Vec<String> = expected.into_iter().map(|event| event.id).collect();
        assert_eq!(
            &expected[expected.len() - 2..],
            &[
                "unknown-older-session".to_string(),
                "unknown-newer-session".to_string(),
            ]
        );
        for offset in [-2, 0, 1, 7, 9, 100] {
            let actual = load_events_for_session_after_count(&db, "sess-2".to_string(), offset)
                .await
                .unwrap();
            let actual: Vec<String> = actual.into_iter().map(|event| event.id).collect();
            assert_eq!(
                actual,
                expected
                    .iter()
                    .skip(offset.max(0) as usize)
                    .cloned()
                    .collect::<Vec<_>>(),
                "offset {offset} preserves the original stable run/sequence/session-rowid order"
            );
        }
    }

    #[tokio::test]
    async fn limited_reads_keep_sql_limit_and_offset_semantics_for_both_sources() {
        use cairn_db::storage::history_pack::testing::{publish_for_test, read_both};
        let (db, events) = parity_db("app-limit-semantics").await;
        publish_for_test(&db, "exec-1").await;
        for (limit, offset, expected) in
            [(0, 0, 0), (-1, -2, 6), (-5, 2, 4), (2, -1, 2), (3, 99, 0)]
        {
            let (hot, pack) = read_both(&db, || async {
                load_events_limited(&db, "run-1".to_string(), limit, offset)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|event| format!("{event:?}"))
                    .collect::<Vec<_>>()
            })
            .await;
            assert_eq!(hot, pack, "limit {limit}, offset {offset}");
            assert_eq!(hot.len(), expected, "limit {limit}, offset {offset}");
            if offset <= 0 && limit != 0 {
                assert!(hot[0].contains(&events.plain));
            }
        }
    }

    #[tokio::test]
    async fn skyline_tail_after_an_edge_reads_only_what_follows_it() {
        use cairn_db::storage::events::history::statements;
        let db = cairn_db::storage::migrated_test_db("skyline-edge").await;
        // A rotation lineage of six runs, three per session, 500 events each.
        // Runs 5 and 6 start in the same second, so their rowid orders them.
        db.execute_script(
            "INSERT INTO sessions (id, chat_id, backend, status, sequence, created_at, updated_at)
              VALUES ('sky-1', 'sky-chat', 'claude', 'closed', 1, 1, 1);
             INSERT INTO sessions (id, chat_id, backend, status, sequence, created_at, updated_at, parent_session_id)
              VALUES ('sky-2', 'sky-chat', 'claude', 'open', 2, 2, 2, 'sky-1');
             UPDATE sessions SET replaced_by_id = 'sky-2' WHERE id = 'sky-1';
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 6)
             INSERT INTO runs (id, session_id, status, created_at, updated_at)
             SELECT 'sky-run-' || i, CASE WHEN i <= 3 THEN 'sky-1' ELSE 'sky-2' END, 'exited',
                    CASE WHEN i = 6 THEN 50 ELSE 10 * i END, 1
             FROM n;
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i + 1 < 3000)
             INSERT INTO events (id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
             SELECT 'sky-e-' || i, 'sky-run-' || (i / 500 + 1),
                    CASE WHEN i < 1500 THEN 'sky-1' ELSE 'sky-2' END, i % 500, i, 'assistant',
                    '{\"eventType\":\"assistant\",\"content\":\"' || hex(randomblob(512)) || '\",\"isError\":false}', i
             FROM n;",
        )
        .await
        .unwrap();
        let lineage = load_session_lineage_ids(&db, "sky-2").await.unwrap();
        assert_eq!(lineage, ["sky-1", "sky-2"]);
        let full = load_events_for_session_after_count(&db, "sky-2".to_string(), 0)
            .await
            .unwrap();
        assert_eq!(full.len(), 3000);
        let ids = |events: &[Event]| events.iter().map(|e| e.id.clone()).collect::<Vec<_>>();
        let last_edge = edge_after(&db, &lineage, full.last().unwrap())
            .await
            .unwrap();

        for cut in [1usize, 499, 500, 1499, 1500, 2500, 2999, 3000] {
            let edge = edge_after(&db, &lineage, &full[cut - 1])
                .await
                .unwrap()
                .expect("a lineage run's event has an edge");
            let before = db.read_statement_count();
            let tail = load_lineage_events_after_edge(&db, &lineage, edge)
                .await
                .unwrap();
            let statements_read = db.read_statement_count() - before;
            let counted = load_events_for_session_after_count(&db, "sky-2".to_string(), cut as i64)
                .await
                .unwrap();
            assert_eq!(
                ids(&tail.events),
                ids(&counted),
                "cut {cut}: the tail past the edge is the tail past the count"
            );
            assert_eq!(
                tail.edge,
                if cut < full.len() {
                    last_edge
                } else {
                    Some(edge)
                },
                "cut {cut}"
            );
            // One statement names the runs from the edge's on and one reads
            // each of them past the edge. Nothing before the edge is named.
            let runs_from_edge = 6 - (cut - 1) / 500;
            assert_eq!(statements_read, 1 + runs_from_edge, "cut {cut}");
        }

        let text = |value: &str| Value::Text(value.to_string());
        let runs_plan = cairn_db::storage::query_plan(
            &db,
            &lineage_runs_from_edge_sql("?, ?"),
            vec![
                text("sky-1"),
                text("sky-2"),
                Value::Integer(10),
                Value::Integer(10),
                Value::Integer(1),
            ],
        )
        .await;
        assert!(
            runs_plan.contains("idx_runs_session_id_created_at") && !runs_plan.contains("SCAN"),
            "the runs after an edge are a seek: {runs_plan}"
        );
        let events_plan = cairn_db::storage::query_plan(
            &db,
            &statements::run_after_sequence(),
            vec![text("sky-run-1"), Value::Integer(5)],
        )
        .await;
        assert!(
            events_plan.contains("idx_events_run_sequence")
                && !events_plan.contains("SCAN")
                && !cairn_db::storage::plan_has_sort(&events_plan),
            "a run's events past a sequence are a range seek: {events_plan}"
        );
    }

    async fn parity_db(
        name: &str,
    ) -> (
        Arc<LocalDb>,
        cairn_db::storage::history_pack::testing::FixtureEvents,
    ) {
        use cairn_db::storage::history_pack::testing::seed_fixture_execution;
        let db = Arc::new(cairn_db::storage::migrated_test_db(name).await);
        let events = seed_fixture_execution(&db, name).await;
        (db, events)
    }

    #[tokio::test]
    async fn every_app_read_is_the_same_through_a_pack() {
        use cairn_db::storage::history_pack::testing::{evict_all, publish_for_test, read_both};
        let (db, events) = parity_db("app-parity").await;
        publish_for_test(&db, "exec-1").await;

        let (hot, forced) = read_both(&db, || every_app_read(&db)).await;
        assert_eq!(hot, forced);
        let joined = hot.join("\n");
        assert!(joined.contains("the restored body"));
        assert!(
            joined.contains("bodyWithheld"),
            "the list withholds what it never renders"
        );
        assert!(
            joined.contains("read_segments: Some"),
            "the lean projection attaches segments: {joined}"
        );

        let (hot_detail, forced_detail) = read_both(&db, || async {
            (
                format!(
                    "{:?}",
                    load_event_by_id(db.clone(), "run-1", &events.read_result).unwrap()
                ),
                locate_job_event(&db, "job-1", &events.second_run)
                    .await
                    .unwrap(),
                locate_job_event(&db, "job-1", "absent").await.unwrap(),
            )
        })
        .await;
        assert_eq!(hot_detail, forced_detail);
        assert!(hot_detail.0.contains("fn main()"), "{}", hot_detail.0);
        assert_eq!(
            hot_detail.1,
            Some(TranscriptPosition {
                run_seq: 2,
                sequence: 1
            })
        );
        assert_eq!(hot_detail.2, None);

        // With the hot rows gone, only the pack can answer.
        evict_all(&db).await;
        assert_eq!(hot, every_app_read(&db).await);
        assert!(load_event_by_id(db.clone(), "run-1", &events.read_result)
            .unwrap()
            .is_some());
        assert_eq!(
            locate_job_event(&db, "job-1", &events.second_run)
                .await
                .unwrap(),
            hot_detail.1
        );
    }

    /// The list's lean projection backfills a missing cache row for a hot event.
    /// A pack's rows are frozen: the same miss stays a miss and writes nothing.
    #[tokio::test]
    async fn the_read_token_backfill_writes_nothing_for_a_pack_row() {
        use cairn_db::storage::events::history::HistorySource;
        use cairn_db::storage::history_pack::testing::publish_for_test;
        let (db, _) = parity_db("app-backfill").await;
        db.execute("DELETE FROM event_read_tokens", ())
            .await
            .unwrap();
        publish_for_test(&db, "exec-1").await;
        let cached = "SELECT COUNT(*) FROM event_read_tokens";

        db.set_history_source_override(Some(HistorySource::Pack));
        let _ = list_events(db.clone(), "run-1").unwrap();
        assert_eq!(db.query_opt_i64(cached, ()).await.unwrap(), Some(0));

        db.set_history_source_override(None);
        let _ = list_events(db.clone(), "run-1").unwrap();
        assert_eq!(
            db.query_opt_i64(cached, ()).await.unwrap(),
            Some(1),
            "the hot path still backfills"
        );
    }

    fn read_cost(db: &LocalDb) -> (usize, usize, usize, usize) {
        (
            db.read_checkout_count(),
            db.read_statement_count(),
            db.statement_count(),
            db.read_transaction_count(),
        )
    }

    fn assert_read_cost(
        db: &LocalDb,
        start: (usize, usize, usize, usize),
        expected: usize,
        transactions: usize,
        label: &str,
    ) {
        let end = read_cost(db);
        assert_eq!(
            (
                end.0 - start.0,
                end.1 - start.1,
                end.2 - start.2,
                end.3 - start.3
            ),
            (expected, expected, expected, transactions),
            "{label}: checkouts, read statements, all statements, explicit read transactions"
        );
    }

    async fn explain(db: &LocalDb, sql: &str, params: Vec<Value>) -> Vec<String> {
        db.query_all(format!("EXPLAIN QUERY PLAN {sql}"), params, |row| {
            row.text(3)
        })
        .await
        .unwrap()
    }

    /// Each step of a transcript page is an index seek, so a page costs what it
    /// returns rather than what precedes it. Turso keeps no statistics, so the
    /// plan is the only evidence an index is load-bearing.
    #[tokio::test]
    async fn transcript_window_statements_stay_on_their_indexes() {
        use cairn_db::storage::events::history::statements;

        let db = cairn_db::storage::migrated_test_db("transcript-window-plans.db").await;
        let text = |value: &str| Value::Text(value.to_string());

        let page_plan = explain(
            &db,
            &statements::run_window(&EventFilter::projecting(list_bodies())),
            vec![
                text("run-1"),
                Value::Integer(i64::MAX),
                Value::Integer(i64::MIN),
                Value::Integer(500),
            ],
        )
        .await;
        assert!(
            page_plan
                .iter()
                .any(|step| step.contains("USING INDEX idx_events_run_sequence")),
            "the page step must seek idx_events_run_sequence, got {page_plan:?}"
        );
        assert!(
            !page_plan
                .iter()
                .any(|step| step.contains("SCAN") || cairn_db::storage::plan_has_sort(step)),
            "the page step must neither scan nor sort, got {page_plan:?}"
        );

        for count in [256, 512] {
            let sessions: Vec<String> = (0..count).map(|n| format!("session-{n}")).collect();
            let (placeholders, binds) = text_in_list(&sessions);
            let lineage_plan = explain(&db, &lineage_run_positions_sql(&placeholders), binds).await;
            assert!(
                lineage_plan
                    .iter()
                    .any(|step| step.contains("idx_runs_session_id"))
                    && !lineage_plan.iter().any(|step| step.contains("SCAN runs")),
                "lineage must seek session membership at {count} binds: {lineage_plan:?}"
            );
            // Multiple sessions require a global creation-order sort. This
            // statement predates the reader seam; it is not a page keyset.
        }
        let locate_plan = explain(&db, statements::LOCATE_EVENT, vec![text("event-1")]).await;
        assert!(
            locate_plan
                .iter()
                .any(|step| step.contains("sqlite_autoindex_events_1"))
                && !locate_plan.iter().any(|step| step.contains("SCAN")),
            "locating one event must use its primary key: {locate_plan:?}"
        );
        let delta_plan = explain(
            &db,
            &statements::session_page(&EventFilter::projecting(list_bodies()), false),
            vec![text("session-1"), Value::Integer(1000), Value::Integer(-1)],
        )
        .await;
        assert!(
            delta_plan
                .iter()
                .any(|step| step.contains("idx_events_session_id"))
                && !delta_plan
                    .iter()
                    .any(|step| step.contains("SCAN") || cairn_db::storage::plan_has_sort(step)),
            "delta must seek its session and rowid cursor: {delta_plan:?}"
        );

        let runs_plan = explain(&db, JOB_RUN_ORDINALS_SQL, vec![text("job-1")]).await;
        assert!(
            runs_plan
                .iter()
                .any(|step| step.contains("USING INDEX idx_runs_job_id")),
            "the run list must seek idx_runs_job_id, got {runs_plan:?}"
        );

        // Turso may intersect the turn index with the run index
        // (`MULTI-INDEX AND events (idx_events_turn_id, ...)`); either way the
        // turn index drives it and nothing is scanned.
        let turn_plan = explain(
            &db,
            statements::TURN_START,
            vec![text("turn-1"), text("run-1")],
        )
        .await;
        assert!(
            turn_plan
                .iter()
                .any(|step| step.contains("idx_events_turn_id"))
                && !turn_plan.iter().any(|step| step.contains("SCAN")),
            "the turn snap must seek idx_events_turn_id, got {turn_plan:?}"
        );
    }

    /// A chat coordinate a run list emits resolves to the same run after a run
    /// that sorts earlier is inserted and an earlier run is deleted.
    #[tokio::test]
    async fn emitted_run_ordinals_round_trip_across_an_early_insert_and_a_gap() {
        let db = cairn_db::storage::migrated_test_db("run-seq-round-trip").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/nonexistent',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at) VALUES('j','p','complete',1,1);
             INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
               VALUES('r1','p','j','exited',10,10);
             INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
               VALUES('r2','p','j','exited',20,20);
             INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
               VALUES('r0','p','j','exited',5,5);
             DELETE FROM runs WHERE id = 'r1';",
        )
        .await
        .unwrap();
        let emitted: Vec<(String, i64)> = load_job_run_ordinals(&db, "j")
            .await
            .unwrap()
            .into_iter()
            .map(|run| (run.id, run.ordinal))
            .collect();
        assert_eq!(emitted, vec![("r2".to_string(), 2), ("r0".to_string(), 3)]);
        for (run, ordinal) in emitted {
            let resolved = db
                .read(move |conn| {
                    Box::pin(async move {
                        cairn_db::storage::address_lookup::RUN_BY_SEQ
                            .fetch_one(conn, ("j", ordinal))
                            .await?
                            .map(|row| row.text(0))
                            .transpose()
                    })
                })
                .await
                .unwrap();
            assert_eq!(resolved.as_deref(), Some(run.as_str()), "chat/{ordinal}");
        }
    }
}

#[cfg(test)]
#[test]
fn job_wait_readers_share_the_permission_predicate() {
    let source = include_str!("queries.rs")
        .split("#[cfg(test)]\n#[test]\nfn job_wait_readers_share_the_permission_predicate")
        .next()
        .unwrap();
    let (_, query) = source
        .split_once("SELECT 1 FROM permission_requests pr JOIN runs r ON pr.run_id = r.id")
        .unwrap();
    assert!(query
        .lines()
        .take(45)
        .any(|line| line.contains("pending_permission_card_sql!()")));
}
