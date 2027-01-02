use super::history_error;
use super::window::{JobRun, LogicalPosition, TranscriptPosition};
use cairn_db::error::CairnError;
use cairn_db::sql::text_in_list;
use cairn_db::storage::events::history::HistoryReader;
use cairn_db::storage::message_replacements::{
    derived_item_id, effects_notice_event, effects_notice_id, installed_history, positioned_layout,
    retained_carrier_items, HistoryReplacement, JournalPosition, JournalRejected, SuffixPlacement,
};
use cairn_db::storage::{DbError, LocalDb, RowExt};
use cairn_domain::Event;
use std::collections::{HashMap, HashSet};

#[derive(Default)]
pub(super) struct ActiveWindowHistory {
    pub(super) revision: i64,
    relocated: HashSet<String>,
    suffix: SuffixPlacement,
    run_sequences: HashMap<String, i64>,
    pub(super) slots: Vec<PlacedSlot>,
}

pub(super) struct PlacedSlot {
    pub(super) position: TranscriptPosition,
    slot_run_id: String,
    slot_event_id: String,
    retained_items: i64,
    notices: Vec<PlacedNotice>,
    corrected: Option<(String, String)>,
}

struct PlacedNotice {
    operation_id: String,
    text: String,
    corrected: (String, String),
}

impl ActiveWindowHistory {
    pub(super) fn physical(revision: i64) -> Self {
        Self {
            revision,
            ..Self::default()
        }
    }

    pub(super) fn hides_at(&self, event_id: &str, run_id: &str, sequence: i64) -> bool {
        self.relocated.contains(event_id)
            || self.run_sequences.get(run_id).is_some_and(|&run_seq| {
                self.suffix
                    .hides(event_id, JournalPosition { run_seq, sequence })
            })
    }

    pub(super) fn hides(&self, event: &Event) -> bool {
        self.hides_at(&event.id, &event.run_id, i64::from(event.sequence))
    }

    fn correction_slot(&self, event_id: &str) -> Option<&PlacedSlot> {
        self.slots.iter().find(|slot| {
            slot.corrected
                .as_ref()
                .is_some_and(|(corrected, _)| corrected == event_id)
        })
    }

    pub(super) fn slot_showing(&self, event_id: &str) -> Option<&PlacedSlot> {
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

    pub(super) fn project_delta(
        &self,
        events: Vec<Event>,
    ) -> Vec<(Option<LogicalPosition>, Event)> {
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

    // WHY: Item numbers are addresses, so this order must match the order
    // message_replacements::project_events emits: carrier items, notices, then the correction.
    fn correction_item(&self) -> i64 {
        self.retained_items + self.notices.len() as i64
    }

    pub(super) async fn rows(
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

pub(super) async fn resolve_active_history(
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
