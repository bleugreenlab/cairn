use super::streams::active_stream_event_for_session;
use super::window::resolve_job_transcript_session;
use super::{history_error, run_query_db};
use cairn_db::error::CairnError;
use cairn_db::sql::text_in_list;
use cairn_db::storage::events::history::{
    load_lineage_events_after_count, load_session_lineage_ids, HistoryReader,
};
use cairn_db::storage::{LocalDb, RowExt};
use cairn_db::turso::{params, Value};
use cairn_domain::Event;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkylineEdge {
    pub run_created_at: i64,
    pub run_rowid: i64,
    pub sequence: i64,
}

#[derive(Debug, Clone)]
pub struct SkylineEvents {
    pub events: Vec<Event>,
    pub edge: Option<SkylineEdge>,
}

pub async fn active_stream_event_for_job_skyline(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<Event>, CairnError> {
    let Some(session) = resolve_job_transcript_session(db, job_id.to_string()).await? else {
        return Ok(None);
    };
    let Some(event) = active_stream_event_for_session(db, &session).await? else {
        return Ok(None);
    };
    let owned = db
        .query_opt(
            "SELECT 1 FROM runs WHERE id = ?1 AND job_id = ?2",
            params![event.run_id.as_str(), job_id],
            |row| row.i64(0),
        )
        .await
        .map_err(CairnError::from)?
        .is_some();
    Ok(owned.then_some(event))
}

pub(super) const JOB_SKYLINE_RUNS_SQL: &str = "SELECT id, run_seq FROM runs
    WHERE job_id = ?1 AND run_seq >= ?2 ORDER BY run_seq";

pub async fn list_job_skyline_events(
    db: &LocalDb,
    job_id: &str,
    after: Option<(i64, i64)>,
) -> Result<(Vec<Event>, Option<(i64, i64)>), CairnError> {
    let floor = after.map_or(i64::MIN, |(run_seq, _)| run_seq);
    let runs = db
        .query_all(JOB_SKYLINE_RUNS_SQL, params![job_id, floor], |row| {
            Ok((row.text(0)?, row.i64(1)?))
        })
        .await
        .map_err(CairnError::from)?;
    let mut reader = HistoryReader::new(db);
    let ids: Vec<String> = runs.iter().map(|(id, _)| id.clone()).collect();
    reader.prime_runs(&ids).await.map_err(history_error)?;
    let mut events = Vec::new();
    let mut last = after;
    for (run_id, run_seq) in runs {
        let sequence = after
            .filter(|(edge_run, _)| *edge_run == run_seq)
            .map_or(i64::MIN, |(_, sequence)| sequence);
        for row in reader
            .run_events_after_sequence(&run_id, sequence)
            .await
            .map_err(history_error)?
        {
            last = Some((run_seq, i64::from(row.event.sequence)));
            events.push(row.event);
        }
    }
    Ok((events, last))
}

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

pub(super) async fn edge_after(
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

pub(super) fn lineage_runs_from_edge_sql(placeholders: &str) -> String {
    format!(
        "SELECT id, created_at, rowid FROM runs
         WHERE session_id IN ({placeholders}) AND created_at >= ? AND (created_at > ? OR rowid >= ?)
         ORDER BY created_at ASC, rowid ASC"
    )
}

pub(super) async fn load_lineage_events_after_edge(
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
