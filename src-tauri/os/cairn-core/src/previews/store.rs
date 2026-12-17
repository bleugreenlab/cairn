//! The durable record of branch previews: one `previews` row per project and
//! branch, which every transition rewrites, and the `preview_events`
//! instrument (`docs/previews.md`, "Lifecycle" and "Instrument").
//!
//! Both tables are on the private lineage, so they live in the runner's local
//! database. Every time is unix milliseconds.

use cairn_db::turso::params;
use serde::{Deserialize, Serialize};

use cairn_core_base::storage::{LocalDb, RowExt};

use super::lifecycle::{failure_summary, PreviewFailure};

/// A route an agent asked the preview to open, shown as a link.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Route {
    pub path: String,
    pub label: String,
}

/// One `previews` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreviewRecord {
    pub id: String,
    pub project_id: String,
    pub branch: String,
    pub issue_id: Option<String>,
    pub job_id: Option<String>,
    pub commit_id: Option<String>,
    /// `shared` or `branch`.
    pub runner_kind: String,
    pub runner_commit: Option<String>,
    pub backend_key: Option<String>,
    /// `building`, `starting`, `ready`, `failed` or `stopped`.
    pub state: String,
    /// `branch` or `cairn` for launch failures; `cairn` also marks a capture
    /// harness outage on a still-ready preview.
    pub failure_attribution: Option<String>,
    pub failure: Option<PreviewFailure>,
    pub routes: Vec<Route>,
    pub vite_port: Option<u16>,
    pub runner_port: Option<u16>,
    pub url: Option<String>,
    pub seed_built_at: Option<u64>,
    pub started_at: u64,
    pub ready_at: Option<u64>,
    pub stopped_at: Option<u64>,
    pub stop_reason: Option<String>,
    pub touched_at: u64,
}

impl PreviewRecord {
    /// A preview that has not settled into `failed` or `stopped`.
    pub fn is_live(&self) -> bool {
        matches!(self.state.as_str(), "building" | "starting" | "ready")
    }
}

const COLUMNS: &str = "id, project_id, branch, issue_id, job_id, commit_id, runner_kind, \
     runner_commit, backend_key, state, failure_attribution, failure, routes, vite_port, \
     runner_port, url, seed_built_at, started_at, ready_at, stopped_at, stop_reason, touched_at, failure_log";

fn read_record(row: &cairn_db::turso::Row) -> cairn_core_base::storage::DbResult<PreviewRecord> {
    let opt_u64 = |index| -> cairn_core_base::storage::DbResult<Option<u64>> {
        Ok(row.opt_i64(index)?.map(|value| value.max(0) as u64))
    };
    let opt_port = |index| -> cairn_core_base::storage::DbResult<Option<u16>> {
        Ok(row
            .opt_i64(index)?
            .and_then(|value| u16::try_from(value).ok()))
    };
    let failure = match row.opt_text(11)? {
        Some(summary) => Some(PreviewFailure {
            summary,
            sections: row
                .opt_text(22)?
                .and_then(|log| serde_json::from_str(&log).ok())
                .unwrap_or_default(),
        }),
        None => None,
    };
    Ok(PreviewRecord {
        id: row.text(0)?,
        project_id: row.text(1)?,
        branch: row.text(2)?,
        issue_id: row.opt_text(3)?,
        job_id: row.opt_text(4)?,
        commit_id: row.opt_text(5)?,
        runner_kind: row.text(6)?,
        runner_commit: row.opt_text(7)?,
        backend_key: row.opt_text(8)?,
        state: row.text(9)?,
        failure_attribution: row.opt_text(10)?,
        failure,
        routes: serde_json::from_str(&row.text(12)?).unwrap_or_default(),
        vite_port: opt_port(13)?,
        runner_port: opt_port(14)?,
        url: row.opt_text(15)?,
        seed_built_at: opt_u64(16)?,
        started_at: row.i64(17)?.max(0) as u64,
        ready_at: opt_u64(18)?,
        stopped_at: opt_u64(19)?,
        stop_reason: row.opt_text(20)?,
        touched_at: row.i64(21)?.max(0) as u64,
    })
}

pub async fn load(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> Result<Option<PreviewRecord>, String> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM previews WHERE project_id = ?1 AND branch = ?2"),
        (project_id.to_string(), branch.to_string()),
        read_record,
    )
    .await
    .map_err(|error| format!("read preview {project_id}/{branch}: {error}"))
}

pub async fn load_by_id(db: &LocalDb, id: &str) -> Result<Option<PreviewRecord>, String> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM previews WHERE id = ?1"),
        (id.to_string(),),
        read_record,
    )
    .await
    .map_err(|error| format!("read preview {id}: {error}"))
}

/// A project's previews, most recently touched first.
pub async fn list(db: &LocalDb, project_id: &str) -> Result<Vec<PreviewRecord>, String> {
    db.query_all(
        format!("SELECT {COLUMNS} FROM previews WHERE project_id = ?1 ORDER BY touched_at DESC"),
        (project_id.to_string(),),
        read_record,
    )
    .await
    .map_err(|error| format!("list previews of {project_id}: {error}"))
}

/// Every preview not yet `stopped`, across projects.
pub async fn list_unstopped(db: &LocalDb) -> Result<Vec<PreviewRecord>, String> {
    db.query_all(
        format!("SELECT {COLUMNS} FROM previews WHERE state != 'stopped' ORDER BY touched_at"),
        (),
        read_record,
    )
    .await
    .map_err(|error| format!("list unstopped previews: {error}"))
}

/// Write the whole row, inserting it or replacing the one for its project and
/// branch.
pub async fn save(db: &LocalDb, record: &PreviewRecord) -> Result<(), String> {
    let record = record.clone();
    let id = record.id.clone();
    let routes = serde_json::to_string(&record.routes).unwrap_or_else(|_| "[]".into());
    let (failure, failure_log) = match record.failure {
        Some(failure) => {
            let log = if failure.sections.is_empty() {
                None
            } else {
                Some(
                    serde_json::to_string(&failure.sections)
                        .map_err(|error| format!("encode preview failure log: {error}"))?,
                )
            };
            (Some(failure.summary), log)
        }
        None => (None, None),
    };
    let as_i64 = |value: Option<u64>| value.map(|value| value as i64);
    db.execute(
        format!(
            "INSERT INTO previews ({COLUMNS}) VALUES \
             (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23) \
             ON CONFLICT(project_id, branch) DO UPDATE SET \
             id = excluded.id, issue_id = excluded.issue_id, job_id = excluded.job_id, \
             commit_id = excluded.commit_id, runner_kind = excluded.runner_kind, \
             runner_commit = excluded.runner_commit, backend_key = excluded.backend_key, \
             state = excluded.state, failure_attribution = excluded.failure_attribution, \
             failure = excluded.failure, failure_log = excluded.failure_log, routes = excluded.routes, vite_port = excluded.vite_port, \
             runner_port = excluded.runner_port, url = excluded.url, \
             seed_built_at = excluded.seed_built_at, started_at = excluded.started_at, \
             ready_at = excluded.ready_at, stopped_at = excluded.stopped_at, \
             stop_reason = excluded.stop_reason, touched_at = excluded.touched_at"
        ),
        params![
            record.id,
            record.project_id,
            record.branch,
            record.issue_id,
            record.job_id,
            record.commit_id,
            record.runner_kind,
            record.runner_commit,
            record.backend_key,
            record.state,
            record.failure_attribution,
            failure,
            routes,
            record.vite_port.map(i64::from),
            record.runner_port.map(i64::from),
            record.url,
            as_i64(record.seed_built_at),
            record.started_at as i64,
            as_i64(record.ready_at),
            as_i64(record.stopped_at),
            record.stop_reason,
            record.touched_at as i64,
            failure_log
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write preview {id}: {error}"))
}

/// Move a preview's idle clock to `at`. Returns whether a row was there.
pub async fn touch(db: &LocalDb, project_id: &str, branch: &str, at: u64) -> Result<bool, String> {
    db.execute(
        "UPDATE previews SET touched_at = MAX(touched_at, ?3) WHERE project_id = ?1 AND branch = ?2",
        params![project_id.to_string(), branch.to_string(), at as i64],
    )
    .await
    .map(|changed| changed > 0)
    .map_err(|error| format!("touch preview {project_id}/{branch}: {error}"))
}

/// What happened to a preview, as `preview_events.kind` spells it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventKind {
    Started,
    Ready,
    Opened,
    Stopped,
    FailedBranch,
    CairnUnavailable,
}

impl EventKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Ready => "ready",
            Self::Opened => "opened",
            Self::Stopped => "stopped",
            Self::FailedBranch => "failed_branch",
            Self::CairnUnavailable => "cairn_unavailable",
        }
    }
}

/// One `preview_events` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreviewEvent {
    pub project_id: String,
    pub issue_id: Option<String>,
    pub branch: String,
    pub commit_id: Option<String>,
    pub kind: EventKind,
    pub actor: Option<String>,
    /// `pr_card`, `agent` or `resource`.
    pub source: &'static str,
    /// Non-secret particulars as JSON.
    pub detail: Option<serde_json::Value>,
    pub at: u64,
}

pub async fn record_event(db: &LocalDb, event: &PreviewEvent) -> Result<(), String> {
    let event = event.clone();
    db.execute(
        "INSERT INTO preview_events (id, project_id, issue_id, branch, commit_id, kind, actor, source, detail, at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            uuid::Uuid::now_v7().to_string(),
            event.project_id,
            event.issue_id,
            event.branch,
            event.commit_id,
            event.kind.as_str(),
            event.actor,
            event.source,
            event.detail.map(|detail| detail.to_string()),
            event.at as i64
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("record preview event: {error}"))
}

/// The detail of the newest event of `kind` for a branch at or after `since`.
pub async fn latest_event_detail(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    kind: EventKind,
    since: u64,
) -> Result<Option<serde_json::Value>, String> {
    let detail = db
        .query_opt(
            "SELECT detail FROM preview_events \
             WHERE project_id = ?1 AND branch = ?2 AND kind = ?3 AND at >= ?4 \
             ORDER BY at DESC LIMIT 1",
            (
                project_id.to_string(),
                branch.to_string(),
                kind.as_str(),
                since as i64,
            ),
            |row| row.opt_text(0),
        )
        .await
        .map_err(|error| format!("read preview events: {error}"))?
        .flatten();
    Ok(detail.and_then(|detail| serde_json::from_str(&detail).ok()))
}

/// The kinds of a branch's events, oldest first: what tests and the
/// instrument read.
pub async fn event_kinds(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> Result<Vec<String>, String> {
    db.query_all(
        "SELECT kind FROM preview_events WHERE project_id = ?1 AND branch = ?2 ORDER BY at, rowid",
        (project_id.to_string(), branch.to_string()),
        |row| row.text(0),
    )
    .await
    .map_err(|error| format!("read preview events: {error}"))
}

/// Trusted failure evidence for this attempt and commit, including a capture
/// failure on an otherwise running preview. Callers must still compare this
/// commit's UI tree with the landing head; evidence never carries across UI trees.
pub async fn current_cairn_unavailable(
    db: &LocalDb,
    record: &PreviewRecord,
) -> Result<Option<String>, String> {
    if record.failure_attribution.as_deref() != Some("cairn") {
        return Ok(None);
    }
    db.query_opt(
        "SELECT detail FROM preview_events WHERE project_id = ?1 AND branch = ?2 \
         AND commit_id IS ?3 AND kind = 'cairn_unavailable' AND at >= ?4 \
         ORDER BY at DESC, rowid DESC LIMIT 1",
        params![
            record.project_id.clone(),
            record.branch.clone(),
            record.commit_id.clone(),
            record.started_at as i64
        ],
        |row| row.opt_text(0),
    )
    .await
    .map(|detail| {
        detail.flatten().and_then(|detail| {
            serde_json::from_str::<serde_json::Value>(&detail)
                .ok()?
                .get("message")?
                .as_str()
                .map(failure_summary)
        })
    })
    .map_err(|error| format!("read trusted preview failure: {error}"))
}

/// Record a harness failure without stopping a usable preview. The conditional
/// update prevents a late capture from poisoning a new head, route set or start.
/// The event and visible attribution commit together.
pub(crate) async fn record_capture_failure(
    db: &LocalDb,
    record: &PreviewRecord,
    message: &str,
    source: &'static str,
    actor: Option<String>,
    at: u64,
) -> Result<(), String> {
    let record = record.clone();
    let message = failure_summary(message);
    db.write(move |conn| {
        let record = record.clone();
        let message = message.clone();
        let actor = actor.clone();
        Box::pin(async move {
            let changed = conn.execute(
                "UPDATE previews SET failure_attribution = 'cairn', failure = ?1, failure_log = NULL \
                 WHERE id = ?2 AND commit_id IS ?3 AND started_at = ?4 \
                 AND ready_at IS ?5 AND routes = ?6 AND state = 'ready'",
                params![
                    message.clone(),
                    record.id.clone(),
                    record.commit_id.clone(),
                    record.started_at as i64,
                    record.ready_at.map(|value| value as i64),
                    serde_json::to_string(&record.routes).unwrap_or_else(|_| "[]".into())
                ],
            ).await?;
            if changed > 0 {
                let detail = serde_json::json!({
                    "phase": "capture",
                    "previewId": record.id,
                    "startedAt": record.started_at,
                    "message": message,
                });
                conn.execute(
                    "INSERT INTO preview_events (id, project_id, issue_id, branch, commit_id, kind, actor, source, detail, at) \
                     VALUES (?1, ?2, ?3, ?4, ?5, 'cairn_unavailable', ?6, ?7, ?8, ?9)",
                    params![
                        uuid::Uuid::now_v7().to_string(),
                        record.project_id,
                        record.issue_id,
                        record.branch,
                        record.commit_id,
                        actor,
                        source,
                        detail.to_string(),
                        at as i64
                    ],
                ).await?;
            }
            Ok(())
        })
    }).await.map_err(|error| format!("record preview capture failure: {error}"))
}

/// A recovered harness no longer makes the current preview unavailable.
pub(crate) async fn clear_capture_failure(
    db: &LocalDb,
    record: &PreviewRecord,
) -> Result<(), String> {
    db.execute(
        "UPDATE previews SET failure_attribution = NULL, failure = NULL, failure_log = NULL \
         WHERE id = ?1 AND commit_id IS ?2 AND started_at = ?3 \
         AND ready_at IS ?4 AND routes = ?5 AND state = 'ready'",
        params![
            record.id.clone(),
            record.commit_id.clone(),
            record.started_at as i64,
            record.ready_at.map(|value| value as i64),
            serde_json::to_string(&record.routes).unwrap_or_else(|_| "[]".into())
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("clear preview capture failure: {error}"))
}
