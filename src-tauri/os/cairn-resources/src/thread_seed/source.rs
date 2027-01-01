use std::collections::HashMap;

use cairn_core::transcripts::history::{load_job_history_reporting, HistoryMode};
use cairn_core_base::storage::{DbResult, LocalDb};
use cairn_db::storage::message_replacements::HistoryReplacement;

use crate::transcript::{EventRow, TurnBlock};

pub(super) struct ActiveSource {
    pub(super) ids: Vec<String>,
    pub(super) events: Vec<EventRow>,
    pub(super) replacements: Vec<HistoryReplacement>,
}

pub(super) async fn load_active_source(db: &LocalDb, job_id: &str) -> DbResult<ActiveSource> {
    let history = load_job_history_reporting(db, job_id, HistoryMode::Active).await?;
    Ok(ActiveSource {
        ids: history
            .events
            .iter()
            .map(|event| event.id.clone())
            .collect(),
        events: history.events.into_iter().map(EventRow::from).collect(),
        replacements: history.replacements,
    })
}

pub(super) fn current_revision(replacements: &[HistoryReplacement]) -> i64 {
    replacements.last().map_or(0, |change| change.revision)
}

pub(super) struct CacheReuse<'a, 'b> {
    pub(super) ids: &'a [String],
    pub(super) blocks: &'a [TurnBlock<'b>],
    pub(super) replacements: &'a [HistoryReplacement],
    pub(super) audit_ids: Option<&'a [String]>,
}

pub(super) async fn audit_order_if_needed(
    db: &LocalDb,
    job_id: &str,
    replacements: &[HistoryReplacement],
) -> Result<Option<Vec<String>>, String> {
    if replacements
        .iter()
        .all(|change| change.context_event_id == change.cut_event_id)
    {
        return Ok(None);
    }
    let audit = load_job_history_reporting(db, job_id, HistoryMode::Audit)
        .await
        .map_err(|error| format!("Failed to read audit history for cached context: {error}"))?;
    Ok(Some(
        audit.events.into_iter().map(|event| event.id).collect(),
    ))
}

impl CacheReuse<'_, '_> {
    pub(super) fn limit(&self, revision: i64) -> Result<usize, String> {
        let later: Vec<&HistoryReplacement> = self
            .replacements
            .iter()
            .filter(|change| change.revision > revision)
            .collect();
        if later.is_empty() {
            return Ok(usize::MAX);
        }
        let position = self
            .ids
            .iter()
            .position(|id| {
                later.iter().any(|change| {
                    *id == change.replacement_event_id
                        || id
                            .strip_prefix(change.cut_event_id.as_str())
                            .is_some_and(|rest| rest.starts_with(":item:"))
                })
            })
            .ok_or_else(|| {
                "a replacement's position is absent from active history, so cached thread \
                 context cannot be checked against it"
                    .to_string()
            })?;
        let mut limit = match position.checked_sub(1) {
            Some(previous) => block_index_of(self.blocks, previous),
            None => 0,
        };
        for change in later
            .iter()
            .filter(|change| change.context_event_id != change.cut_event_id)
        {
            let audit = self.audit_ids.ok_or_else(|| {
                "an earlier context boundary needs the audit order to be located".to_string()
            })?;
            let boundary = audit
                .iter()
                .position(|id| *id == change.context_event_id)
                .ok_or("a replacement's context boundary is absent from audit history")?;
            let active: HashMap<&str, usize> = self
                .ids
                .iter()
                .enumerate()
                .map(|(index, id)| (id.as_str(), index))
                .collect();
            let preceding = audit[..boundary]
                .iter()
                .rev()
                .find_map(|id| active.get(id.as_str()).copied());
            limit = limit.min(preceding.map_or(0, |at| block_index_of(self.blocks, at)));
        }
        Ok(limit)
    }
}

fn block_index_of(blocks: &[TurnBlock<'_>], position: usize) -> usize {
    let mut end = 0;
    for (index, block) in blocks.iter().enumerate() {
        end += block.events.len();
        if position < end {
            return index;
        }
    }
    blocks.len()
}

pub(super) fn block_before(end_block: i64, limit: usize) -> bool {
    usize::try_from(end_block).is_ok_and(|end| end < limit)
}

pub(super) async fn reusable_eras(
    db: &LocalDb,
    job_id: &str,
    reuse: &CacheReuse<'_, '_>,
    limit: usize,
) -> Result<Vec<cairn_core_base::threads::eras::ThreadEra>, String> {
    let mut eras = cairn_core_base::threads::eras::list_eras(db, job_id, i64::MAX, 0)
        .await
        .map_err(|error| format!("Failed to load thread eras: {error}"))?;
    eras.reverse();
    let mut kept = Vec::with_capacity(eras.len());
    for era in eras {
        let bound = reuse.limit(era.history_revision)?.min(limit);
        if !block_before(era.end_block, bound) {
            break;
        }
        kept.push(era);
    }
    kept.reverse();
    Ok(kept)
}
