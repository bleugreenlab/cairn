use cairn_db::turso::params;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::project_services::declaration::ScheduleEntry;
use crate::project_services::ServiceOwner;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

use super::{
    protocol::{CallerFrame, CallerKind},
    state::Cell,
    types::{CallError, CallRequest, PlacementRetry, PLACEMENT_RETRIES, PLACEMENT_UNAVAILABLE},
};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

const SCHEDULE_RECHECK: Duration = Duration::from_secs(60);

#[async_trait::async_trait]
pub trait ScheduleHost: Send + Sync + 'static {
    async fn project_schedule_db(&self, project_id: &str) -> Result<Arc<LocalDb>, String>;
    fn project_services_current(&self) -> bool;
    async fn invoke_scheduled_service(&self, request: CallRequest) -> Result<Value, CallError>;
    async fn log_scheduled_service(&self, cell: &Cell, generation: u64, text: &str);
    async fn notify_schedule_owner(
        &self,
        db: &LocalDb,
        owner: &ServiceOwner,
        key: &str,
        content: &str,
    ) -> Result<(), String>;
}

pub fn wake_schedule(host: impl ScheduleHost, cell: &Arc<Cell>) {
    let mut task = cell.schedule_task.lock().unwrap();
    task.epoch += 1;
    if task.running {
        cell.schedule_changed.notify_one();
        return;
    }
    task.running = true;
    cairn_common::task::spawn(run_schedule(host, cell.clone()));
}

async fn run_schedule(host: impl ScheduleHost, cell: Arc<Cell>) {
    loop {
        let epoch = cell.schedule_task.lock().unwrap().epoch;
        let rows = match host.project_schedule_db(&cell.project_id).await {
            Ok(db) => list(&db, &cell.project_id, &cell.owner, &cell.service).await,
            Err(error) => Err(error),
        };
        let rows = match rows {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(%error, service = %cell.service, "could not read a service schedule");
                tokio::select! {
                    () = tokio::time::sleep(SCHEDULE_RECHECK) => {}
                    () = cell.schedule_changed.notified() => {}
                }
                continue;
            }
        };
        if rows.is_empty() {
            let mut task = cell.schedule_task.lock().unwrap();
            if task.epoch == epoch {
                task.running = false;
                return;
            }
            continue;
        }
        let now = chrono::Utc::now().timestamp();
        if fire_due(&host, &cell, &rows, now).await > 0 {
            continue;
        }
        let next = rows
            .iter()
            .filter_map(|row| row.next_due_at(now))
            .min()
            .unwrap_or(now + SCHEDULE_RECHECK.as_secs() as i64);
        let wait =
            Duration::from_secs(next.saturating_sub(now).max(1) as u64).min(SCHEDULE_RECHECK);
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            () = cell.schedule_changed.notified() => {}
        }
    }
}

pub async fn fire_due(
    host: &impl ScheduleHost,
    cell: &Arc<Cell>,
    rows: &[ScheduleRow],
    now: i64,
) -> usize {
    let mut due_count = 0;
    for row in rows {
        if let Some(due) = row.due_at(now) {
            if fire_occurrence(host, cell, row, due).await {
                due_count += 1;
            }
        }
    }
    due_count
}

pub fn occurrence_at(due: i64) -> String {
    chrono::DateTime::from_timestamp(due, 0)
        .map(|at| at.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| due.to_string())
}

async fn fire_occurrence(
    host: &impl ScheduleHost,
    cell: &Cell,
    row: &ScheduleRow,
    due: i64,
) -> bool {
    if cell.owner == ServiceOwner::Project && !host.project_services_current() {
        if !cell.deferral_noted.swap(true, Ordering::AcqRel) {
            let at = occurrence_at(due);
            host.log_scheduled_service(
                cell,
                0,
                &format!(
                    "scheduled `{}` due {at} deferred: a project's services start after the \
                     runner's startup catch-up brings its base tip current, and it runs then",
                    row.method
                ),
            )
            .await;
        }
        return false;
    }
    let db = match host.project_schedule_db(&cell.project_id).await {
        Ok(db) => db,
        Err(error) => {
            tracing::warn!(%error, service = %cell.service, "could not reach a service's schedule");
            return true;
        }
    };
    let (project_id, owner, service) = (&cell.project_id, &cell.owner, &cell.service);
    match claim(&db, project_id, owner, service, &row.entry_key, due).await {
        Ok(true) => {}
        Ok(false) => return true,
        Err(error) => {
            tracing::warn!(%error, service = %cell.service, "could not claim a scheduled occurrence");
            return true;
        }
    }
    let mut began_at = due;
    let outcome = if cell.state.lock().unwrap().sticky_stop {
        Outcome::Skipped(
            "the service is stopped; start or restart it to resume its schedule".into(),
        )
    } else {
        let request = CallRequest {
            project_id: project_id.clone(),
            project_key: cell.project_key.clone(),
            owner: owner.clone(),
            service: service.clone(),
            method: row.method.clone(),
            params: row.args.clone(),
            caller: CallerFrame {
                kind: CallerKind::Schedule,
                acting_for: owner.acting_home(&cell.project_key),
                agent: None,
                viewer: None,
                instrument: None,
            },
            timeout: None,
        };
        match host.invoke_scheduled_service(request).await {
            Ok(_) => Outcome::Ok,
            Err(error) if error.code == PLACEMENT_UNAVAILABLE => {
                match retry_unplaced(host, cell, &db, row, due, &error).await {
                    None => return false,
                    Some(first) => {
                        began_at = first;
                        Outcome::Failed {
                            kind: error.code.clone(),
                            error: error.to_string(),
                        }
                    }
                }
            }
            Err(error) => Outcome::Failed {
                kind: error.code.clone(),
                error: error.to_string(),
            },
        }
    };
    // WHY: Use the last source read, not the serving source: a failed replacement still counts as an owner's rewrite.
    let source_hash = {
        let state = cell.state.lock().unwrap();
        state.last_source_hash.clone().or_else(|| {
            state
                .current
                .as_ref()
                .map(|current| current.source_hash.clone())
        })
    };
    cell.placement_retries
        .lock()
        .unwrap()
        .remove(&row.entry_key);
    let notice = match settle(
        &db,
        project_id,
        owner,
        service,
        &row.entry_key,
        &outcome,
        source_hash.as_deref(),
        chrono::Utc::now().timestamp(),
    )
    .await
    {
        Ok(notice) => notice,
        Err(error) => {
            tracing::warn!(%error, service = %cell.service, "could not record a scheduled outcome");
            None
        }
    };
    if let (Some(notice), Outcome::Failed { error, .. }) = (&notice, &outcome) {
        let home = cell.home();
        let content = streak_notice(&home, service, row, began_at, error, notice);
        let key = format!("service-schedule:{home}:{}", row.entry_key);
        if let Err(error) = host.notify_schedule_owner(&db, owner, &key, &content).await {
            tracing::warn!(%error, service = %cell.service, "could not send a schedule failure notice");
        }
    }
    true
}

async fn retry_unplaced(
    host: &impl ScheduleHost,
    cell: &Cell,
    db: &LocalDb,
    row: &ScheduleRow,
    due: i64,
    error: &CallError,
) -> Option<i64> {
    let retry = {
        let mut retries = cell.placement_retries.lock().unwrap();
        let retry = retries
            .entry(row.entry_key.clone())
            .or_insert_with(|| PlacementRetry {
                due,
                refusals: 0,
                refusal: String::new(),
            });
        retry.refusals += 1;
        retry.refusal = error.message.clone();
        retry.clone()
    };
    if retry.due < due || retry.refusals > PLACEMENT_RETRIES {
        return Some(retry.due);
    }
    if let Err(unclaim) = unclaim(
        db,
        &cell.project_id,
        &cell.owner,
        &cell.service,
        &row.entry_key,
        due,
        row.last_fired_occurrence_at,
    )
    .await
    {
        tracing::warn!(error = %unclaim, service = %cell.service, "could not release a refused occurrence");
        return Some(retry.due);
    }
    let generation = cell.state.lock().unwrap().generation;
    host.log_scheduled_service(
        cell,
        generation,
        &format!(
            "scheduled `{}` due {} could not be placed ({}); retrying ({} of {PLACEMENT_RETRIES})",
            row.method,
            occurrence_at(due),
            error.message,
            retry.refusals,
        ),
    )
    .await;
    None
}

const NOTICE_ERROR_CHARS: usize = 1_500;

pub const NOTICE_WINDOW_SECS: i64 = 24 * 60 * 60;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoticeWindow {
    pub opened_at: i64,
    pub kinds: Vec<String>,
    pub streaks: i64,
    pub failures: i64,
    pub source_hash: Option<String>,
    pub closed: bool,
}

impl NoticeWindow {
    pub fn closes_at(&self) -> i64 {
        self.opened_at + NOTICE_WINDOW_SECS
    }

    pub fn quiet(&self, now: i64, source_hash: Option<&str>) -> bool {
        !self.closed
            && now < self.closes_at()
            && match (self.source_hash.as_deref(), source_hash) {
                (Some(then), Some(current)) => then == current,
                _ => true,
            }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Notice {
    Streak {
        window: NoticeWindow,
        previous: Option<NoticeWindow>,
    },
    NewKind {
        window: NoticeWindow,
    },
}

fn next_window(
    prior_failures: i64,
    window: Option<NoticeWindow>,
    outcome: &Outcome,
    now: i64,
    source_hash: Option<&str>,
) -> (Option<NoticeWindow>, Option<Notice>) {
    let Outcome::Failed { kind, .. } = outcome else {
        return (window, None);
    };
    if prior_failures > 0 {
        return (
            window.map(|mut window| {
                window.failures += 1;
                window
            }),
            None,
        );
    }
    match window {
        Some(mut window) if window.quiet(now, source_hash) => {
            window.streaks += 1;
            window.failures += 1;
            if window.kinds.contains(kind) {
                return (Some(window), None);
            }
            window.kinds.push(kind.clone());
            (Some(window.clone()), Some(Notice::NewKind { window }))
        }
        previous => {
            let window = NoticeWindow {
                opened_at: now,
                kinds: vec![kind.clone()],
                streaks: 1,
                failures: 1,
                source_hash: source_hash.map(str::to_string),
                closed: false,
            };
            (
                Some(window.clone()),
                Some(Notice::Streak {
                    window,
                    previous: previous.filter(|previous| previous.streaks > 1),
                }),
            )
        }
    }
}

fn window_of(json: Option<String>) -> Option<NoticeWindow> {
    json.and_then(|json| serde_json::from_str(&json).ok())
}

fn window_json(window: &Option<NoticeWindow>) -> Option<String> {
    window
        .as_ref()
        .map(|window| serde_json::to_string(window).expect("a notice window serializes"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleRow {
    pub entry_key: String,
    pub method: String,
    pub args: Value,
    pub every_ms: i64,
    pub anchor_at: i64,
    pub last_fired_occurrence_at: Option<i64>,
    pub last_run_at: Option<i64>,
    pub last_status: Option<String>,
    pub last_error: Option<String>,
    pub consecutive_failures: i64,
    pub notice_window: Option<NoticeWindow>,
}

impl ScheduleRow {
    pub fn due_at(&self, now: i64) -> Option<i64> {
        cairn_attention::wakes::due_occurrence(self.anchor_at, self.every_ms, now)
            .filter(|due| self.last_fired_occurrence_at.is_none_or(|last| *due > last))
    }

    pub fn next_due_at(&self, now: i64) -> Option<i64> {
        cairn_attention::wakes::next_occurrence(self.anchor_at, self.every_ms, now)
    }
}

pub fn every_text(every_ms: i64) -> String {
    const UNITS: [(i64, &str); 4] = [
        (86_400_000, "d"),
        (3_600_000, "h"),
        (60_000, "m"),
        (1_000, "s"),
    ];
    UNITS
        .iter()
        .find(|(size, _)| every_ms % size == 0)
        .map(|(size, unit)| format!("{}{unit}", every_ms / size))
        .unwrap_or_else(|| format!("{every_ms}ms"))
}

const COLUMNS: &str =
    "entry_key, method, args_json, every_ms, anchor_at, last_fired_occurrence_at, \
     last_run_at, last_status, last_error, consecutive_failures, notice_window";

fn row_of(row: &cairn_db::turso::Row) -> DbResult<ScheduleRow> {
    Ok(ScheduleRow {
        entry_key: row.text(0)?,
        method: row.text(1)?,
        args: serde_json::from_str(&row.text(2)?).unwrap_or(Value::Null),
        every_ms: row.i64(3)?,
        anchor_at: row.i64(4)?,
        last_fired_occurrence_at: row.opt_i64(5)?,
        last_run_at: row.opt_i64(6)?,
        last_status: row.opt_text(7)?,
        last_error: row.opt_text(8)?,
        consecutive_failures: row.i64(9)?,
        notice_window: window_of(row.opt_text(10)?),
    })
}

pub async fn list(
    db: &LocalDb,
    project_id: &str,
    owner: &ServiceOwner,
    service: &str,
) -> Result<Vec<ScheduleRow>, String> {
    let (project_id, owner, service) = (
        project_id.to_string(),
        owner.key().to_string(),
        service.to_string(),
    );
    db.read(move |conn| {
        let (project_id, owner, service) = (project_id.clone(), owner.clone(), service.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    &format!(
                        "SELECT {COLUMNS} FROM service_schedules
                         WHERE project_id = ?1 AND owner_thread = ?2 AND service = ?3
                         ORDER BY method, every_ms, entry_key"
                    ),
                    params![project_id.as_str(), owner.as_str(), service.as_str()],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(row_of(&row)?);
            }
            Ok(out)
        })
    })
    .await
    .map_err(|error| format!("Failed to read the service's schedule: {error}"))
}

pub async fn scheduled_services(
    db: &LocalDb,
    project_id: &str,
) -> Result<Vec<(ServiceOwner, String)>, String> {
    let project_id = project_id.to_string();
    db.read(move |conn| {
        let project_id = project_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT DISTINCT s.owner_thread, s.service, t.name, parent.name
                     FROM service_schedules s
                     LEFT JOIN threads t ON t.id = s.owner_thread
                     LEFT JOIN threads parent ON parent.id = t.parent_thread_id
                     WHERE s.project_id = ?1
                     ORDER BY s.owner_thread, s.service",
                    params![project_id.as_str()],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                let (owner, service, name) = (row.text(0)?, row.text(1)?, row.opt_text(2)?);
                let parent = row.opt_text(3)?;
                let owner = match (owner.is_empty(), name) {
                    (true, _) => ServiceOwner::Project,
                    (false, Some(name)) => ServiceOwner::Thread {
                        id: owner,
                        home: cairn_db::lineage::thread_home(name, parent),
                    },
                    (false, None) => continue,
                };
                out.push((owner, service));
            }
            Ok(out)
        })
    })
    .await
    .map_err(|error| format!("Failed to list scheduled services: {error}"))
}

pub async fn sync(
    db: &LocalDb,
    project_id: &str,
    owner: &ServiceOwner,
    service: &str,
    entries: &[ScheduleEntry],
    now: i64,
) -> Result<bool, String> {
    let declared: Vec<(String, String, String, i64)> = entries
        .iter()
        .map(|entry| {
            (
                entry.key(),
                entry.method.clone(),
                entry.args.to_string(),
                entry.every_ms,
            )
        })
        .collect();
    let (project_id, owner, service) = (
        project_id.to_string(),
        owner.key().to_string(),
        service.to_string(),
    );
    db.write(move |conn| {
        let (project_id, owner, service, declared) = (
            project_id.clone(),
            owner.clone(),
            service.clone(),
            declared.clone(),
        );
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT entry_key FROM service_schedules
                     WHERE project_id = ?1 AND owner_thread = ?2 AND service = ?3",
                    params![project_id.as_str(), owner.as_str(), service.as_str()],
                )
                .await?;
            let mut stored = Vec::new();
            while let Some(row) = rows.next().await? {
                stored.push(row.text(0)?);
            }
            drop(rows);
            for key in stored
                .iter()
                .filter(|key| !declared.iter().any(|(declared, ..)| declared == *key))
            {
                conn.execute(
                    "DELETE FROM service_schedules
                     WHERE project_id = ?1 AND owner_thread = ?2 AND service = ?3 AND entry_key = ?4",
                    params![project_id.as_str(), owner.as_str(), service.as_str(), key.as_str()],
                )
                .await?;
            }
            for (key, method, args, every_ms) in &declared {
                if stored.contains(key) {
                    continue;
                }
                let anchor_at = now + (every_ms + 999) / 1_000;
                conn.execute(
                    "INSERT INTO service_schedules
                     (project_id, owner_thread, service, entry_key, method, args_json, every_ms,
                      anchor_at, created_at, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?9)",
                    params![
                        project_id.as_str(),
                        owner.as_str(),
                        service.as_str(),
                        key.as_str(),
                        method.as_str(),
                        args.as_str(),
                        *every_ms,
                        anchor_at,
                        now
                    ],
                )
                .await?;
            }
            Ok(!declared.is_empty())
        })
    })
    .await
    .map_err(|error| format!("Failed to record the service's schedule: {error}"))
}

pub async fn retain_services(
    db: &LocalDb,
    project_id: &str,
    owner: &ServiceOwner,
    declared: &[String],
) -> Result<(), String> {
    let (project_id, owner, declared) = (
        project_id.to_string(),
        owner.key().to_string(),
        declared.to_vec(),
    );
    db.write(move |conn| {
        let (project_id, owner, declared) = (project_id.clone(), owner.clone(), declared.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT DISTINCT service FROM service_schedules
                     WHERE project_id = ?1 AND owner_thread = ?2",
                    params![project_id.as_str(), owner.as_str()],
                )
                .await?;
            let mut gone = Vec::new();
            while let Some(row) = rows.next().await? {
                let service = row.text(0)?;
                if !declared.contains(&service) {
                    gone.push(service);
                }
            }
            drop(rows);
            for service in gone {
                conn.execute(
                    "DELETE FROM service_schedules
                     WHERE project_id = ?1 AND owner_thread = ?2 AND service = ?3",
                    params![project_id.as_str(), owner.as_str(), service.as_str()],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("Failed to prune service schedules: {error}"))
}

pub async fn claim(
    db: &LocalDb,
    project_id: &str,
    owner: &ServiceOwner,
    service: &str,
    entry_key: &str,
    due: i64,
) -> Result<bool, String> {
    let key = (
        project_id.to_string(),
        owner.key().to_string(),
        service.to_string(),
        entry_key.to_string(),
    );
    db.write(move |conn| {
        let (project_id, owner, service, entry_key) = key.clone();
        Box::pin(async move {
            let changed = conn
                .execute(
                    "UPDATE service_schedules SET last_fired_occurrence_at = ?5, updated_at = ?5
                     WHERE project_id = ?1 AND owner_thread = ?2 AND service = ?3 AND entry_key = ?4
                       AND (last_fired_occurrence_at IS NULL OR last_fired_occurrence_at < ?5)",
                    params![
                        project_id.as_str(),
                        owner.as_str(),
                        service.as_str(),
                        entry_key.as_str(),
                        due
                    ],
                )
                .await?;
            Ok(changed == 1)
        })
    })
    .await
    .map_err(|error| format!("Failed to claim a scheduled occurrence: {error}"))
}

pub async fn unclaim(
    db: &LocalDb,
    project_id: &str,
    owner: &ServiceOwner,
    service: &str,
    entry_key: &str,
    due: i64,
    prior: Option<i64>,
) -> Result<(), String> {
    let key = (
        project_id.to_string(),
        owner.key().to_string(),
        service.to_string(),
        entry_key.to_string(),
    );
    db.write(move |conn| {
        let (project_id, owner, service, entry_key) = key.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE service_schedules SET last_fired_occurrence_at = ?6
                 WHERE project_id = ?1 AND owner_thread = ?2 AND service = ?3 AND entry_key = ?4
                   AND last_fired_occurrence_at = ?5",
                params![
                    project_id.as_str(),
                    owner.as_str(),
                    service.as_str(),
                    entry_key.as_str(),
                    due,
                    prior
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("Failed to release a scheduled occurrence: {error}"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Ok,
    Failed { kind: String, error: String },
    Skipped(String),
}

#[allow(clippy::too_many_arguments)]
pub async fn settle(
    db: &LocalDb,
    project_id: &str,
    owner: &ServiceOwner,
    service: &str,
    entry_key: &str,
    outcome: &Outcome,
    source_hash: Option<&str>,
    now: i64,
) -> Result<Option<Notice>, String> {
    let key = (
        project_id.to_string(),
        owner.key().to_string(),
        service.to_string(),
        entry_key.to_string(),
    );
    let (status, error) = match outcome {
        Outcome::Ok => ("ok", None),
        Outcome::Failed { error, .. } => ("failed", Some(error.clone())),
        Outcome::Skipped(reason) => ("skipped", Some(reason.clone())),
    };
    let (outcome, source_hash) = (outcome.clone(), source_hash.map(str::to_string));
    db.write(move |conn| {
        let (project_id, owner, service, entry_key) = key.clone();
        let (error, outcome, source_hash) = (error.clone(), outcome.clone(), source_hash.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT consecutive_failures, notice_window FROM service_schedules
                     WHERE project_id = ?1 AND owner_thread = ?2 AND service = ?3 AND entry_key = ?4",
                    params![
                        project_id.as_str(),
                        owner.as_str(),
                        service.as_str(),
                        entry_key.as_str()
                    ],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let (prior, window) = (row.i64(0)?, window_of(row.opt_text(1)?));
            drop(rows);
            let (window, notice) =
                next_window(prior, window, &outcome, now, source_hash.as_deref());
            let failures = match status {
                "ok" => 0,
                "failed" => prior + 1,
                _ => prior,
            };
            conn.execute(
                "UPDATE service_schedules
                 SET last_run_at = ?5, last_status = ?6, last_error = ?7,
                     consecutive_failures = ?8, notice_window = ?9, updated_at = ?5
                 WHERE project_id = ?1 AND owner_thread = ?2 AND service = ?3 AND entry_key = ?4",
                params![
                    project_id.as_str(),
                    owner.as_str(),
                    service.as_str(),
                    entry_key.as_str(),
                    now,
                    status,
                    error.as_deref(),
                    failures,
                    window_json(&window).as_deref()
                ],
            )
            .await?;
            Ok(notice)
        })
    })
    .await
    .map_err(|error| format!("Failed to record a scheduled outcome: {error}"))
}

pub async fn end_notice_windows(
    db: &LocalDb,
    project_id: &str,
    owner: &ServiceOwner,
    service: &str,
) -> Result<(), String> {
    let (project_id, owner, service) = (
        project_id.to_string(),
        owner.key().to_string(),
        service.to_string(),
    );
    db.write(move |conn| {
        let (project_id, owner, service) = (project_id.clone(), owner.clone(), service.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT entry_key, notice_window FROM service_schedules
                     WHERE project_id = ?1 AND owner_thread = ?2 AND service = ?3
                       AND notice_window IS NOT NULL",
                    params![project_id.as_str(), owner.as_str(), service.as_str()],
                )
                .await?;
            let mut open = Vec::new();
            while let Some(row) = rows.next().await? {
                if let Some(window) = window_of(row.opt_text(1)?).filter(|window| !window.closed) {
                    open.push((row.text(0)?, window));
                }
            }
            drop(rows);
            for (entry_key, mut window) in open {
                window.closed = true;
                conn.execute(
                    "UPDATE service_schedules SET notice_window = ?5
                     WHERE project_id = ?1 AND owner_thread = ?2 AND service = ?3 AND entry_key = ?4",
                    params![
                        project_id.as_str(),
                        owner.as_str(),
                        service.as_str(),
                        entry_key.as_str(),
                        window_json(&Some(window)).as_deref()
                    ],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("Failed to end a schedule's quiet window: {error}"))
}

fn utc(secs: i64) -> String {
    chrono::DateTime::from_timestamp(secs, 0)
        .map(|at| at.format("%Y-%m-%d %H:%M:%S UTC").to_string())
        .unwrap_or_else(|| secs.to_string())
}

fn kinds_text(kinds: &[String]) -> String {
    kinds
        .iter()
        .map(|kind| format!("`{kind}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

pub fn window_summary(window: &NoticeWindow) -> String {
    format!(
        "{} streaks, {} failed occurrences since {} (kinds: {})",
        window.streaks,
        window.failures,
        utc(window.opened_at),
        kinds_text(&window.kinds)
    )
}

pub fn streak_notice(
    home: &str,
    service: &str,
    row: &ScheduleRow,
    due: i64,
    error: &str,
    notice: &Notice,
) -> String {
    let at = utc(due);
    let mut quoted: String = error.chars().take(NOTICE_ERROR_CHARS).collect();
    if error.chars().nth(NOTICE_ERROR_CHARS).is_some() {
        quoted.push('…');
    }
    let (method, every) = (&row.method, every_text(row.every_ms));
    let ends = "writing, starting, stopping, or restarting the service ends the window";
    match notice {
        Notice::Streak { window, previous } => {
            let mut text = format!(
                "Service `{service}`'s scheduled `{method}` (every {every}) started failing at \
                 the {at} occurrence: {quoted}\n\nThis is the only notice for this failure \
                 streak: later failures are recorded in {home}/log and on {home}/status without \
                 waking you, and the next success ends the streak. Until {closes}, a new streak \
                 that fails with {kinds} again is recorded the same way with no notice; a \
                 failure of another kind sends one, and {ends}.",
                closes = utc(window.closes_at()),
                kinds = kinds_text(&window.kinds),
            );
            if let Some(previous) = previous {
                text.push_str(&format!(
                    "\n\nThe window before this one held {}.",
                    window_summary(previous)
                ));
            }
            text
        }
        Notice::NewKind { window } => {
            let kind = window.kinds.last().map(String::as_str).unwrap_or_default();
            format!(
                "Service `{service}`'s scheduled `{method}` (every {every}) started failing \
                 again at the {at} occurrence, with a kind of failure not reported before, \
                 `{kind}`: {quoted}\n\nThis window holds {summary}. Until {closes}, a new \
                 streak of one of these kinds is recorded in {home}/log and on {home}/status \
                 with no notice; a failure of another kind sends one, and {ends}.",
                summary = window_summary(window),
                closes = utc(window.closes_at()),
            )
        }
    }
}

pub async fn resume_schedules(
    host: &impl super::sources::ApplySourceHost,
    project_ids: impl IntoIterator<Item = String>,
) {
    for project_id in project_ids {
        let db = match host.project_schedule_db(&project_id).await {
            Ok(db) => db,
            Err(error) => {
                tracing::warn!(%error, project_id, "could not reach a project's service schedules");
                continue;
            }
        };
        let services = match scheduled_services(&db, &project_id).await {
            Ok(services) if services.is_empty() => continue,
            Ok(services) => services,
            Err(error) => {
                tracing::warn!(%error, project_id, "could not list scheduled services");
                continue;
            }
        };
        let key = match host.project_service_key(&project_id).await {
            Ok(key) => key,
            Err(error) => {
                tracing::warn!(%error, project_id, "could not resolve a project key for services");
                continue;
            }
        };
        for (owner, service) in services {
            let cell = host
                .service_supervisor()
                .cell(&project_id, &key, &owner, &service);
            wake_schedule(host.clone(), &cell);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(method: &str, every_ms: i64) -> ScheduleEntry {
        ScheduleEntry {
            every: every_text(every_ms),
            every_ms,
            method: method.into(),
            args: Value::Null,
        }
    }

    #[tokio::test]
    async fn sync_keeps_cadence_across_declarations() {
        let db = cairn_core_base::storage::migrated_test_db("service-schedules.db").await;
        crate::project_services::testing::seed_project(&db).await;
        let owner = ServiceOwner::Project;
        let refresh = entry("refresh", 15 * 60_000);
        assert!(sync(
            &db,
            "p",
            &owner,
            "board",
            std::slice::from_ref(&refresh),
            1_000
        )
        .await
        .unwrap());
        let rows = list(&db, "p", &owner, "board").await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].anchor_at, 1_000 + 900);

        assert!(claim(&db, "p", &owner, "board", &rows[0].entry_key, 1_900)
            .await
            .unwrap());

        let prune = entry("prune", 86_400_000);
        sync(
            &db,
            "p",
            &owner,
            "board",
            &[prune.clone(), refresh.clone()],
            5_000,
        )
        .await
        .unwrap();
        let rows = list(&db, "p", &owner, "board").await.unwrap();
        let kept = rows.iter().find(|row| row.method == "refresh").unwrap();
        assert_eq!(kept.anchor_at, 1_900);
        assert_eq!(kept.last_fired_occurrence_at, Some(1_900));
        let added = rows.iter().find(|row| row.method == "prune").unwrap();
        assert_eq!(added.anchor_at, 5_000 + 86_400);

        sync(&db, "p", &owner, "board", &[prune], 6_000)
            .await
            .unwrap();
        assert_eq!(list(&db, "p", &owner, "board").await.unwrap().len(), 1);
        retain_services(&db, "p", &owner, &[]).await.unwrap();
        assert!(list(&db, "p", &owner, "board").await.unwrap().is_empty());
    }

    fn failed(kind: &str) -> Outcome {
        Outcome::Failed {
            kind: kind.into(),
            error: format!("it failed ({kind})"),
        }
    }

    async fn board(name: &str) -> (LocalDb, String) {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        crate::project_services::testing::seed_project(&db).await;
        let owner = ServiceOwner::Project;
        sync(&db, "p", &owner, "board", &[entry("tick", 5 * 60_000)], 0)
            .await
            .unwrap();
        let key = list(&db, "p", &owner, "board").await.unwrap()[0]
            .entry_key
            .clone();
        (db, key)
    }

    async fn settle_as(
        db: &LocalDb,
        key: &str,
        outcome: Outcome,
        source: &str,
        now: i64,
    ) -> Option<Notice> {
        settle(
            db,
            "p",
            &ServiceOwner::Project,
            "board",
            key,
            &outcome,
            Some(source),
            now,
        )
        .await
        .unwrap()
    }

    async fn board_row(db: &LocalDb) -> ScheduleRow {
        list(db, "p", &ServiceOwner::Project, "board")
            .await
            .unwrap()
            .remove(0)
    }

    #[tokio::test]
    async fn a_streak_notifies_once() {
        let (db, key) = board("service-schedule-streak.db").await;
        let first = settle_as(&db, &key, failed("deadline"), "v1", 300).await;
        assert!(
            matches!(first, Some(Notice::Streak { previous: None, .. })),
            "{first:?}"
        );
        assert_eq!(
            settle_as(&db, &key, failed("deadline"), "v1", 600).await,
            None
        );
        assert_eq!(
            settle_as(&db, &key, Outcome::Skipped("stopped".into()), "v1", 900).await,
            None
        );
        let row = board_row(&db).await;
        assert_eq!(row.consecutive_failures, 2);
        assert_eq!(row.last_status.as_deref(), Some("skipped"));
        assert_eq!(settle_as(&db, &key, Outcome::Ok, "v1", 1_200).await, None);
        assert_eq!(board_row(&db).await.consecutive_failures, 0);
    }

    #[tokio::test]
    async fn a_window_quiets_known_kinds_and_names_a_new_one() {
        let (db, key) = board("service-schedule-window.db").await;
        assert!(settle_as(&db, &key, failed("deadline"), "v1", 300)
            .await
            .is_some());
        settle_as(&db, &key, failed("deadline"), "v1", 600).await;
        settle_as(&db, &key, Outcome::Ok, "v1", 900).await;
        assert_eq!(
            settle_as(&db, &key, failed("deadline"), "v1", 1_200).await,
            None,
            "the same kind again is not news"
        );
        settle_as(&db, &key, Outcome::Ok, "v1", 1_500).await;
        let Some(Notice::NewKind { window }) =
            settle_as(&db, &key, failed("store"), "v1", 1_800).await
        else {
            panic!("a new kind is news");
        };
        assert_eq!(window.kinds, ["deadline", "store"]);
        assert_eq!((window.streaks, window.failures), (3, 4));
        assert_eq!(window.opened_at, 300);
        settle_as(&db, &key, Outcome::Ok, "v1", 2_100).await;
        assert_eq!(
            settle_as(&db, &key, failed("store"), "v1", 2_400).await,
            None
        );
        let row = board_row(&db).await;
        let window = row.notice_window.unwrap();
        assert_eq!((window.streaks, window.failures), (4, 5));
        assert_eq!(row.consecutive_failures, 1);
    }

    #[tokio::test]
    async fn a_window_ends_with_time_a_rewrite_or_an_owner_action() {
        let (db, key) = board("service-schedule-window-end.db").await;
        settle_as(&db, &key, failed("deadline"), "v1", 300).await;
        settle_as(&db, &key, Outcome::Ok, "v1", 600).await;
        settle_as(&db, &key, failed("deadline"), "v1", 900).await;
        settle_as(&db, &key, Outcome::Ok, "v1", 1_200).await;

        let late = 300 + NOTICE_WINDOW_SECS;
        let Some(Notice::Streak { window, previous }) =
            settle_as(&db, &key, failed("deadline"), "v1", late).await
        else {
            panic!("a streak past the window is news");
        };
        assert_eq!((window.opened_at, window.streaks), (late, 1));
        let previous = previous.expect("the last window held two streaks");
        assert_eq!((previous.streaks, previous.failures), (2, 2));
        settle_as(&db, &key, Outcome::Ok, "v1", late + 300).await;

        let rewritten = settle_as(&db, &key, failed("deadline"), "v2", late + 600).await;
        assert!(
            matches!(rewritten, Some(Notice::Streak { previous: None, .. })),
            "{rewritten:?}"
        );
        settle_as(&db, &key, Outcome::Ok, "v2", late + 900).await;
        assert_eq!(
            settle_as(&db, &key, failed("deadline"), "v2", late + 1_200).await,
            None
        );
        settle_as(&db, &key, Outcome::Ok, "v2", late + 1_500).await;

        end_notice_windows(&db, "p", &ServiceOwner::Project, "board")
            .await
            .unwrap();
        assert!(board_row(&db).await.notice_window.unwrap().closed);
        let Some(Notice::Streak { previous, .. }) =
            settle_as(&db, &key, failed("deadline"), "v2", late + 1_800).await
        else {
            panic!("a streak after the owner acted is news");
        };
        assert_eq!(previous.map(|previous| previous.streaks), Some(2));
    }
}
