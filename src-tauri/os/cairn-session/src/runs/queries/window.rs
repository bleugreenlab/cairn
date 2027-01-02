use super::active_history::{resolve_active_history, ActiveWindowHistory};
use super::history_error;
use super::projection::{apply_lean_read_projection, list_bodies};
use super::streams::active_stream_event_for_session;
use cairn_db::error::CairnError;
use cairn_db::storage::events::history::{
    statements::JOB_RUN_ORDINALS, EventFilter, HistoryReader,
};
use cairn_db::storage::message_replacements::{installed_revision, JournalRejected};
use cairn_db::storage::session_rollovers::{applied_for_job, unseen_runs, RolloverEdge};
use cairn_db::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_domain::Event;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

pub const TRANSCRIPT_PAGE_LIMIT: usize = 500;

const TRANSCRIPT_PAGE_LIMIT_MAX: usize = 2_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TranscriptPosition {
    pub run_seq: i64,
    pub sequence: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum TranscriptWindow {
    Tail {
        limit: usize,
    },
    Before {
        position: TranscriptPosition,
        limit: usize,
    },
    After {
        rowid: i64,
    },
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JobTranscriptWindow {
    pub events: Vec<Event>,
    pub run_ordinals: std::collections::HashMap<String, i64>,
    pub last_rowid: Option<i64>,
    pub older: Option<TranscriptPosition>,
    pub streaming: Option<Event>,
    pub history_revision: i64,
    pub logical_positions: std::collections::HashMap<String, LogicalPosition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub history_notice: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub rollovers: Vec<TranscriptRollover>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TranscriptRollover {
    pub id: String,
    pub from: TranscriptPosition,
    pub through: TranscriptPosition,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub unseen_runs: Vec<i64>,
    pub summary: String,
    pub successor_session_id: Option<String>,
}

async fn live_rollovers(
    db: &LocalDb,
    job_id: &str,
    runs: &[JobRun],
) -> Result<Vec<TranscriptRollover>, CairnError> {
    let position = |edge: &RolloverEdge| TranscriptPosition {
        run_seq: edge.position.run_seq,
        sequence: edge.position.sequence,
    };
    Ok(applied_for_job(db, job_id)
        .await
        .map_err(CairnError::from)?
        .into_iter()
        .map(|rollover| TranscriptRollover {
            unseen_runs: unseen_runs(
                &rollover.source_session_id,
                rollover.from.position,
                rollover.through.position,
                runs.iter()
                    .map(|run| (run.ordinal, run.session_id.as_deref())),
            ),
            from: position(&rollover.from),
            through: position(&rollover.through),
            id: rollover.id,
            summary: rollover.summary,
            successor_session_id: rollover.successor_session_id,
        })
        .collect())
}

pub const HISTORY_FALLBACK_NOTICE: &str = "An edit to a message in this thread could not be applied, so this view shows every message as it was originally sent.";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LogicalPosition {
    pub run_seq: i64,
    pub sequence: i64,
    pub item: i64,
}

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
    let mut reader = HistoryReader::new(db);
    // WHY: Capture the arrival ceiling before membership, so a newly inserted run cannot
    // contribute a row below the ceiling but be absent from this read's run list.
    let mut run_watermarks = if matches!(window, TranscriptWindow::Before { .. }) {
        HashMap::new()
    } else {
        reader
            .hot_job_run_watermarks(job_id)
            .await
            .map_err(history_error)?
    };
    let job_runs = load_job_run_ordinals(db, job_id).await?;
    let (history, history_notice) =
        match resolve_active_history(db, &mut reader, job_id, &job_runs).await? {
            Ok(history) => (history, None),
            Err(rejected) => (
                physical_history(db, job_id, &rejected).await?,
                Some(HISTORY_FALLBACK_NOTICE.to_string()),
            ),
        };
    let runs: Vec<_> = job_runs
        .iter()
        .map(|run| (run.id.as_str(), run.ordinal))
        .collect();
    let run_ids: Vec<_> = job_runs.iter().map(|run| run.id.clone()).collect();
    reader.prime_runs(&run_ids).await.map_err(history_error)?;
    if !matches!(window, TranscriptWindow::Before { .. }) {
        reader
            .overlay_packed_run_watermarks(&run_ids, &mut run_watermarks)
            .await
            .map_err(history_error)?;
    }
    let watermark = run_watermarks.values().copied().max();

    let (page, last_rowid, older, read_stream) = match window {
        TranscriptWindow::Tail { limit } => {
            let (page, older) =
                load_transcript_page(&mut reader, &runs, None, limit, &history).await?;
            (page, watermark, older, true)
        }
        TranscriptWindow::Before { position, limit } => {
            let (page, older) =
                load_transcript_page(&mut reader, &runs, Some(position), limit, &history).await?;
            (page, None, older, false)
        }
        TranscriptWindow::After { rowid } => {
            let last_rowid = watermark.map_or(rowid, |watermark| watermark.max(rowid));
            let events = load_job_events_after(&mut reader, &run_watermarks, rowid).await?;
            (history.project_delta(events), Some(last_rowid), None, true)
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
        match resolve_job_transcript_session(db, job_id.to_string()).await? {
            Some(session_id) => active_stream_event_for_session(db, &session_id)
                .await?
                .filter(|event| run_ids.contains(&event.run_id)),
            None => None,
        }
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

    // WHY: physical history shows every message as sent, so no block may stand in for any.
    let rollovers = if history_notice.is_some() {
        Vec::new()
    } else {
        live_rollovers(db, job_id, &job_runs).await?
    };

    Ok(JobTranscriptWindow {
        events,
        run_ordinals,
        last_rowid,
        older,
        streaming,
        history_revision: history.revision,
        logical_positions,
        history_notice,
        rollovers,
    })
}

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

pub(super) struct JobRun {
    pub(super) id: String,
    pub(super) ordinal: i64,
    pub(super) session_id: Option<String>,
}

pub(super) async fn load_job_run_ordinals(
    db: &LocalDb,
    job_id: &str,
) -> Result<Vec<JobRun>, CairnError> {
    db.query_all(JOB_RUN_ORDINALS, params![job_id], |row| {
        Ok(JobRun {
            id: row.text(0)?,
            ordinal: row.i64(1)?,
            session_id: row.opt_text(2)?,
        })
    })
    .await
    .map_err(CairnError::from)
}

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

struct WalkedRow {
    position: TranscriptPosition,
    run_id: String,
    turn_id: Option<String>,
}

struct PageWalk {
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

pub(super) async fn resolve_job_transcript_session(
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
         ORDER BY run_seq DESC
         LIMIT 1",
        params![job_id.as_str()],
        |row| row.opt_text(0),
    )
    .await
    .map_err(CairnError::from)
    .map(Option::flatten)
}

async fn load_job_events_after(
    reader: &mut HistoryReader<'_>,
    run_watermarks: &HashMap<String, i64>,
    cursor: i64,
) -> Result<Vec<Event>, CairnError> {
    let mut rows = Vec::new();
    for (run_id, &through) in run_watermarks
        .iter()
        .filter(|(_, through)| **through > cursor)
    {
        rows.extend(
            reader
                .run_arrivals(
                    run_id,
                    cursor,
                    through,
                    EventFilter::projecting(list_bodies()),
                )
                .await
                .map_err(history_error)?,
        );
    }
    rows.sort_unstable_by_key(|row| row.rowid);
    Ok(rows.into_iter().map(|row| row.event).collect())
}
