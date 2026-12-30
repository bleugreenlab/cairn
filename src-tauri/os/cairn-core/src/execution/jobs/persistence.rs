use super::*;

pub(crate) fn db_internal(message: impl Into<String>) -> DbError {
    DbError::internal(message.into())
}

fn session_from_row(row: &cairn_db::turso::Row) -> DbResult<Session> {
    Ok(Session {
        id: row.text(0)?,
        job_id: row.opt_text(1)?,
        chat_id: row.opt_text(2)?,
        backend: row.text(3)?,
        account_id: row.opt_text(4)?,
        status: row.text(5)?.parse().unwrap_or(SessionStatus::Open),
        parent_session_id: row.opt_text(6)?,
        replaced_by_id: row.opt_text(7)?,
        terminal_reason: row.opt_text(8)?,
        sequence: row.i64(9)? as i32,
        created_at: row.i64(10)?,
        closed_at: row.opt_i64(11)?,
        updated_at: row.i64(12)?,
        backend_id: row.opt_text(13)?,
    })
}

pub async fn load_job_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<DbJob>> {
    let sql = format!("SELECT {JOB_COLUMNS} FROM jobs WHERE id = ?1");
    let mut rows = conn.query(&sql, (job_id,)).await?;
    rows.next()
        .await?
        .map(|row| db_job_from_row(&row))
        .transpose()
}

pub async fn load_job(
    db: Arc<LocalDb>,
    job_id: String,
    context: &'static str,
) -> Result<DbJob, String> {
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            load_job_conn(conn, &job_id)
                .await?
                .ok_or_else(|| DbError::Row(format!("job not found: {job_id}")))
        })
    })
    .await
    .map_err(|e| db_error(context, e))
}

pub(super) async fn load_job_context(
    db: Arc<LocalDb>,
    dbs: std::sync::Arc<cairn_core_base::db::DbState>,
    job_id: String,
) -> Result<(DbJob, String, Option<String>, Option<PathBuf>), String> {
    let (job, project_id, issue_id) = db
        .read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let job = load_job_conn(conn, &job_id)
                    .await?
                    .ok_or_else(|| DbError::Row(format!("job not found: {job_id}")))?;
                Ok((job.clone(), job.project_id.clone(), job.issue_id.clone()))
            })
        })
        .await
        .map_err(|e| db_error("Job not found", e))?;
    let project_path = load_project_path(dbs, project_id.clone()).await?;
    Ok((job, project_id, issue_id, project_path))
}

pub(super) async fn load_project_repo_and_key(
    dbs: std::sync::Arc<cairn_core_base::db::DbState>,
    project_id: String,
) -> Result<(String, String), String> {
    let (repo_path, key) =
        cairn_core_base::projects::crud::resolve_local_repo_path_and_key(&dbs, &project_id)
            .await
            .map_err(|e| db_error("Project not found", DbError::internal(e.to_string())))?;
    let repo_path = repo_path.ok_or_else(|| {
        "Clone this team project's repository before running executions".to_string()
    })?;
    Ok((repo_path, key))
}

pub(super) async fn load_project_path(
    dbs: std::sync::Arc<cairn_core_base::db::DbState>,
    project_id: String,
) -> Result<Option<PathBuf>, String> {
    cairn_core_base::projects::crud::resolve_local_repo_path_and_key(&dbs, &project_id)
        .await
        .map(|(path, _)| path.map(PathBuf::from))
        .map_err(|e| {
            db_error(
                "Failed to load project path",
                DbError::internal(e.to_string()),
            )
        })
}

pub(super) async fn load_execution_seq(
    db: Arc<LocalDb>,
    execution_id: String,
) -> Result<Option<i32>, String> {
    db.read(|conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT seq FROM executions WHERE id = ?1",
                    (execution_id.as_str(),),
                )
                .await?;
            rows.next()
                .await?
                .map(|row| row.opt_i64(0).map(|seq| seq.map(|value| value as i32)))
                .transpose()
                .map(|value| value.flatten())
        })
    })
    .await
    .map_err(|e| db_error("Failed to load execution sequence", e))
}

pub(super) async fn load_display_id(
    db: Arc<LocalDb>,
    project_id: String,
    issue_id: Option<String>,
) -> Result<String, String> {
    db.read(|conn| {
        let project_id = project_id.clone();
        let issue_id = issue_id.clone();
        Box::pin(async move {
            if let Some(issue_id) = issue_id {
                let mut rows = conn
                    .query(
                        "SELECT number FROM issues WHERE id = ?1",
                        (issue_id.as_str(),),
                    )
                    .await?;
                let number = rows
                    .next()
                    .await?
                    .map(|row| row.i64(0))
                    .transpose()?
                    .unwrap_or(0);
                return Ok(number.to_string());
            }

            let mut rows = conn
                .query(
                    "SELECT COUNT(*) FROM executions WHERE project_id = ?1 AND issue_id IS NULL",
                    (project_id.as_str(),),
                )
                .await?;
            let count = rows
                .next()
                .await?
                .map(|row| row.i64(0))
                .transpose()?
                .unwrap_or(0);
            Ok(format!("run{count}"))
        })
    })
    .await
    .map_err(|e| db_error("Failed to load display id", e))
}

pub(super) async fn count_existing_branched_jobs(
    db: Arc<LocalDb>,
    issue_id: Option<String>,
    execution_id: Option<String>,
) -> Result<i64, String> {
    db.read(|conn| {
        let issue_id = issue_id.clone();
        let execution_id = execution_id.clone();
        Box::pin(async move {
            let (sql, value) = if let Some(issue_id) = issue_id {
                (
                    "SELECT COUNT(*) FROM jobs WHERE issue_id = ?1 AND branch IS NOT NULL",
                    Some(issue_id),
                )
            } else if let Some(execution_id) = execution_id {
                (
                    "SELECT COUNT(*) FROM jobs WHERE execution_id = ?1 AND branch IS NOT NULL",
                    Some(execution_id),
                )
            } else {
                return Ok(0);
            };
            let value = value.expect("count value");
            let mut rows = conn.query(sql, (value.as_str(),)).await?;
            rows.next()
                .await?
                .map(|row| row.i64(0))
                .transpose()
                .map(|value| value.unwrap_or(0))
        })
    })
    .await
    .map_err(|e| db_error("Failed to count existing branched jobs", e))
}

async fn resolve_pack_anchor_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job: &DbJob,
    base_commit: Option<&str>,
) -> DbResult<Option<String>> {
    if let Some(parent_job_id) = job.parent_job_id.as_deref() {
        return parent_pack_anchor_conn(conn, parent_job_id).await;
    }

    if let Some(issue_id) = job.issue_id.as_deref() {
        if let Some(parent_branch) =
            crate::issues::relations::resolve_parent_branch(conn, issue_id).await?
        {
            return parent_pack_anchor_by_branch_conn(conn, &job.project_id, &parent_branch).await;
        }
    }

    Ok(base_commit.map(str::to_string))
}

async fn parent_pack_anchor_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    parent_job_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT pack_anchor, base_commit FROM jobs WHERE id = ?1 LIMIT 1",
            (parent_job_id,),
        )
        .await?;
    rows.next()
        .await?
        .map(|row| Ok::<_, DbError>(row.opt_text(0)?.or(row.opt_text(1)?)))
        .transpose()
        .map(Option::flatten)
}

async fn parent_pack_anchor_by_branch_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    branch: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT pack_anchor, base_commit FROM jobs
             WHERE project_id = ?1 AND branch = ?2
             ORDER BY created_at DESC
             LIMIT 1",
            params![project_id, branch],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| Ok::<_, DbError>(row.opt_text(0)?.or(row.opt_text(1)?)))
        .transpose()
        .map(Option::flatten)
}

#[doc(hidden)]
pub async fn update_job_coordinate(
    db: Arc<LocalDb>,
    job_id: String,
    branch: Option<String>,
    base_commit: Option<String>,
    now: i32,
) -> Result<(), String> {
    db.write(|conn| {
        let job_id = job_id.clone();
        let branch = branch.clone();
        let base_commit = base_commit.clone();
        Box::pin(async move {
            let job = load_job_conn(conn, &job_id)
                .await?
                .ok_or_else(|| DbError::Row(format!("job not found: {job_id}")))?;
            let pack_anchor = resolve_pack_anchor_conn(conn, &job, base_commit.as_deref()).await?;
            conn.execute(
                "UPDATE jobs SET branch = ?1, base_commit = ?2,
                     pack_anchor = ?3, updated_at = ?4 WHERE id = ?5",
                params![
                    branch.as_deref(),
                    base_commit.as_deref(),
                    pack_anchor.as_deref(),
                    now,
                    job_id.as_str()
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|e| db_error("Failed to update job coordinate", e))
}

pub(super) async fn load_session_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    session_id: &str,
) -> DbResult<Option<Session>> {
    let sql = format!("SELECT {SESSION_COLUMNS} FROM sessions WHERE id = ?1");
    let mut rows = conn.query(&sql, (session_id,)).await?;
    rows.next()
        .await?
        .map(|row| session_from_row(&row))
        .transpose()
}

#[doc(hidden)]
pub async fn load_session_optional(
    db: Arc<LocalDb>,
    session_id: String,
) -> Result<Option<Session>, String> {
    db.read(|conn| {
        let session_id = session_id.clone();
        Box::pin(async move { load_session_conn(conn, &session_id).await })
    })
    .await
    .map_err(|e| db_error("Failed to load session", e))
}

fn has_history_catalog(db: &LocalDb) -> bool {
    cairn_core_base::storage::events::history::archived_run_sql(db, "r.id") != "0"
}

const ARCHIVED_SESSION_RUNS_SQL: &str = "SELECT m.last_event_at, r.account_id FROM runs r
       JOIN history_tier_runs m ON m.run_id = r.id
       JOIN history_tier h ON h.scope_id = m.scope_id
      WHERE r.session_id = ?1 AND h.evicted_at IS NOT NULL AND m.last_event_at IS NOT NULL
      ORDER BY m.last_event_at DESC LIMIT 1";

async fn newest_archived_session_run(
    conn: &cairn_core_base::storage::TrackedConnection,
    catalog: bool,
    session_id: &str,
) -> DbResult<Option<(i64, Option<String>)>> {
    if !catalog {
        return Ok(None);
    }
    let mut rows = conn
        .query(ARCHIVED_SESSION_RUNS_SQL, params![session_id])
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some((row.i64(0)?, row.opt_text(1)?))),
        None => Ok(None),
    }
}

#[doc(hidden)]
pub async fn load_last_event_time_for_session(
    db: Arc<LocalDb>,
    session_id: String,
) -> Result<Option<i64>, String> {
    let catalog = has_history_catalog(&db);
    db.read(|conn| {
        let session_id = session_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT MAX(created_at) FROM events WHERE session_id = ?1",
                    params![session_id.as_str()],
                )
                .await?;
            let hot = match rows.next().await? {
                Some(row) => row.opt_i64(0)?,
                None => None,
            };
            drop(rows);
            let archived = newest_archived_session_run(conn, catalog, &session_id)
                .await?
                .map(|(at, _)| at);
            Ok(hot.max(archived))
        })
    })
    .await
    .map_err(|e| db_error("Failed to load last event time", e))
}

// WHY: Use the request's launch account; failover can move the session pin after that request.
pub async fn load_last_provider_request_for_session(
    db: Arc<LocalDb>,
    session_id: String,
) -> Result<Option<LastProviderRequest>, String> {
    let catalog = has_history_catalog(&db);
    db.read(|conn| {
        let session_id = session_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT e.created_at, r.account_id FROM events e
                       LEFT JOIN runs r ON r.id = e.run_id
                      WHERE e.session_id = ?1
                        AND e.parent_tool_use_id IS NULL
                        AND (e.input_tokens IS NOT NULL
                          OR e.output_tokens IS NOT NULL
                          OR e.cache_read_tokens IS NOT NULL
                          OR e.cache_create_tokens IS NOT NULL)
                      ORDER BY e.created_at DESC LIMIT 1",
                    params![session_id.as_str()],
                )
                .await?;
            let hot = match rows.next().await? {
                Some(row) => Some(LastProviderRequest {
                    at: row.i64(0)?,
                    account_id: row.opt_text(1)?,
                }),
                None => None,
            };
            drop(rows);
            let archived = newest_archived_session_run(conn, catalog, &session_id)
                .await?
                .map(|(at, account_id)| LastProviderRequest { at, account_id });
            Ok(match (hot, archived) {
                (Some(hot), Some(archived)) if archived.at > hot.at => Some(archived),
                (Some(hot), _) => Some(hot),
                (None, archived) => archived,
            })
        })
    })
    .await
    .map_err(|e| db_error("Failed to load last provider request time", e))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LastProviderRequest {
    pub at: i64,
    pub account_id: Option<String>,
}

pub(super) async fn insert_session_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    session_id: &str,
    job_id: Option<&str>,
    chat_id: Option<&str>,
    backend: &str,
    now: i32,
) -> DbResult<()> {
    conn.execute(
        "INSERT INTO sessions(
            id, job_id, chat_id, backend, status, parent_session_id, replaced_by_id,
            terminal_reason, sequence, created_at, closed_at, updated_at, backend_id
        )
        VALUES (?1, ?2, ?3, ?4, 'open', NULL, NULL, NULL, 1, ?5, NULL, ?5, NULL)",
        params![session_id, job_id, chat_id, backend, now],
    )
    .await?;
    Ok(())
}

async fn resolve_prepare_session_start_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job: &DbJob,
    session: &Session,
    job_backend: &str,
) -> crate::backends::SessionStart {
    if let Some(parent_session_id) = session.parent_session_id.as_deref() {
        match load_session_conn(conn, parent_session_id).await {
            Ok(Some(parent_session)) => {
                let is_rotation_successor =
                    parent_session.replaced_by_id.as_deref() == Some(session.id.as_str());
                let forks_parent = !is_rotation_successor
                    || crate::sessions::queries::continues_closed_work(&parent_session);
                if forks_parent && parent_session.backend == job_backend {
                    if let Some(source_backend_id) = parent_session.backend_id {
                        return crate::backends::SessionStart::Fork {
                            session_id: session.id.clone(),
                            source_backend_id,
                        };
                    }

                    log::warn!(
                        "Session {} was prepared to fork from {} but parent has no confirmed backend_id; starting fresh",
                        &session.id[..session.id.len().min(8)],
                        &parent_session_id[..parent_session_id.len().min(8)]
                    );
                }
            }
            Ok(None) => {
                log::warn!(
                    "Session {} references missing parent session {}; starting fresh",
                    &session.id[..session.id.len().min(8)],
                    &parent_session_id[..parent_session_id.len().min(8)]
                );
            }
            Err(error) => {
                log::warn!(
                    "Failed to load parent session {} for job {}: {}; starting fresh",
                    parent_session_id,
                    job.id,
                    error
                );
            }
        }
    }

    crate::backends::SessionStart::New {
        session_id: session.id.clone(),
    }
}

#[doc(hidden)]
pub async fn prepare_session(
    db: Arc<LocalDb>,
    job_id: String,
    job: DbJob,
    selection: Option<crate::models::ModelSelection>,
    now: i32,
) -> Result<(String, crate::backends::SessionStart, String), String> {
    let seed_db = db.clone();
    let seed_job_id = job_id.clone();
    let prepared = db
        .write(|conn| {
            let job_id = job_id.clone();
            let job = job.clone();
            let selection = selection.clone();
            Box::pin(async move {
                let backend = crate::backends::effective_backend_name(
                    selection.as_ref(),
                    job.model.as_deref(),
                )
                .unwrap_or_else(|| crate::backends::CLAUDE_FAMILY_BACKEND.to_string());
                let session_id = if let Some(sid) = job.current_session_id.as_deref() {
                    sid.to_string()
                } else {
                    let session_id = ids::mint_session_id().into_string();
                    insert_session_conn(
                        conn,
                        &session_id,
                        Some(job_id.as_str()),
                        None,
                        &backend,
                        now,
                    )
                    .await?;
                    conn.execute(
                        "UPDATE jobs SET current_session_id = ?1, updated_at = ?2 WHERE id = ?3",
                        params![session_id.as_str(), now, job_id.as_str()],
                    )
                    .await?;
                    session_id
                };

                let session = load_session_conn(conn, &session_id)
                    .await?
                    .ok_or_else(|| DbError::Row(format!("session not found: {session_id}")))?;
                let session_start =
                    match crate::execution::primer::primed_start_conn(conn, &session.id, &backend)
                        .await?
                    {
                        Some(primed) => primed,
                        None => {
                            resolve_prepare_session_start_conn(conn, &job, &session, &backend).await
                        }
                    };
                let run_start_mode = run_start_mode(&session_start).to_string();
                Ok((session_id, session_start, run_start_mode))
            })
        })
        .await
        .map_err(|e| db_error("Failed to prepare session", e))?;
    crate::orchestrator::wakes::seed_default_job_subscriptions(&seed_db, &seed_job_id)
        .await
        .map_err(|e| db_error("Failed to seed default wake subscriptions", DbError::Row(e)))?;
    Ok(prepared)
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn prepare_session_for_test(
    db: Arc<LocalDb>,
    job_id: &str,
    now: i32,
) -> Result<(String, crate::backends::SessionStart, String), String> {
    let job = load_job(
        db.clone(),
        job_id.to_string(),
        "load job for session preparation",
    )
    .await?;
    prepare_session(db, job_id.to_string(), job, None, now).await
}

pub async fn live_run_for_job(db: &LocalDb, job_id: &str) -> Result<Option<String>, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, status FROM runs WHERE job_id = ?1 ORDER BY created_at DESC LIMIT 1",
                    (job_id.as_str(),),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let status = row
                .text(1)?
                .parse::<RunStatus>()
                .unwrap_or(RunStatus::Crashed);
            if status.is_terminal() {
                return Ok(None);
            }
            Ok(Some(row.text(0)?))
        })
    })
    .await
    .map_err(|e| e.to_string())
}

#[doc(hidden)]
use crate::orchestrator::OpeningVerdict;

#[derive(Clone)]
pub struct RunInsert {
    pub run_id: String,
    pub issue_id: Option<String>,
    pub project_id: Option<String>,
    pub job_id: Option<String>,
    pub status: String,
    pub session_id: Option<String>,
    pub started_at: Option<i32>,
    pub created_at: i32,
    pub updated_at: i32,
    pub start_mode: Option<String>,
    pub warn_existing_active: bool,
}

pub(super) async fn insert_run(db: Arc<LocalDb>, input: RunInsert) -> Result<i64, String> {
    db.write(|conn| {
        let input = input.clone();
        Box::pin(async move { insert_counted_run_conn(conn, &input).await })
    })
    .await
    .map_err(|e| db_error("Failed to create run", e))
}

const RESOLUTION_POLL: std::time::Duration = std::time::Duration::from_millis(10);

enum LaunchInsert {
    Inserted(i64),
    Refused,
    Undecided,
}

#[doc(hidden)]
pub async fn insert_launch_run(
    db: Arc<LocalDb>,
    input: RunInsert,
    verdict: Arc<dyn Fn() -> OpeningVerdict + Send + Sync>,
) -> Result<Option<i64>, String> {
    loop {
        let attempt = db
            .write(|conn| {
                let (input, verdict) = (input.clone(), verdict.clone());
                Box::pin(async move {
                    // WHY: `BEGIN CONCURRENT` takes its snapshot at the first statement. Read before
                    // it, the verdict could miss a resolution whose commit the snapshot includes, and
                    // the shared job row would not conflict.
                    let mut rows = conn
                        .query(
                            "SELECT status FROM jobs WHERE id = ?1",
                            params![input.job_id.as_deref()],
                        )
                        .await?;
                    rows.next().await?;
                    drop(rows);
                    // WHY: an undecided attempt writes nothing, or its retries could keep aborting
                    // the resolution it waits for.
                    match verdict() {
                        OpeningVerdict::Wanted => {}
                        OpeningVerdict::Undecided => return Ok(LaunchInsert::Undecided),
                        OpeningVerdict::Withdrawn => return Ok(LaunchInsert::Refused),
                    }
                    // WHY: pairs with the job row `revoke_for_resolution` writes; without a shared
                    // row a resolution and this insert could each commit unaware of the other.
                    let launchable = conn
                        .execute(
                            "UPDATE jobs SET updated_at = ?2
                              WHERE id = ?1 AND status <> 'cancelled'",
                            params![input.job_id.as_deref(), input.updated_at],
                        )
                        .await?;
                    if launchable == 0 {
                        return Ok(LaunchInsert::Refused);
                    }
                    insert_counted_run_conn(conn, &input)
                        .await
                        .map(LaunchInsert::Inserted)
                })
            })
            .await
            .map_err(|e| db_error("Failed to create run", e))?;
        match attempt {
            LaunchInsert::Inserted(existing_active) => return Ok(Some(existing_active)),
            LaunchInsert::Refused => return Ok(None),
            LaunchInsert::Undecided => tokio::time::sleep(RESOLUTION_POLL).await,
        }
    }
}

async fn insert_counted_run_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    input: &RunInsert,
) -> DbResult<i64> {
    let existing_active = match input.job_id.as_deref() {
        Some(job_id) if input.warn_existing_active => {
            let mut rows = conn
                .query(
                    "SELECT COUNT(*) FROM runs
                      WHERE job_id = ?1 AND status IN ('starting', 'live')",
                    (job_id,),
                )
                .await?;
            rows.next()
                .await?
                .map(|row| row.i64(0))
                .transpose()?
                .unwrap_or(0)
        }
        _ => 0,
    };
    insert_run_conn(conn, input).await?;
    Ok(existing_active)
}

#[doc(hidden)]
pub async fn insert_run_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    input: &RunInsert,
) -> DbResult<()> {
    conn.execute(
        "INSERT INTO runs(
            id, issue_id, project_id, job_id, chat_id, status, session_id,
            error_message, started_at, exited_at, created_at, updated_at,
            exit_reason, start_mode
        )
        VALUES (?1, ?2, ?3, ?4, NULL, ?5, ?6, NULL, ?7, NULL, ?8, ?9, NULL, ?10)",
        params![
            input.run_id.as_str(),
            input.issue_id.as_deref(),
            input.project_id.as_deref(),
            input.job_id.as_deref(),
            input.status.as_str(),
            input.session_id.as_deref(),
            input.started_at,
            input.created_at,
            input.updated_at,
            input.start_mode.as_deref(),
        ],
    )
    .await?;
    if let Some(job_id) = input.job_id.as_deref() {
        crate::execution::resolution_cleanups::note_acquisition_conn(conn, job_id).await?;
    }
    Ok(())
}

#[doc(hidden)]
pub async fn load_run(
    db: Arc<LocalDb>,
    run_id: String,
    context: &'static str,
) -> Result<Run, String> {
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let sql = format!("SELECT {RUN_COLUMNS} FROM runs WHERE id = ?1");
            let mut rows = conn.query(&sql, (run_id.as_str(),)).await?;
            rows.next()
                .await?
                .map(|row| run_from_row(&row))
                .transpose()?
                .ok_or_else(|| DbError::Row(format!("run not found: {run_id}")))
        })
    })
    .await
    .map_err(|e| db_error(context, e))
}

#[doc(hidden)]
pub struct ChildInsert {
    pub job_id: String,
    pub run_id: String,
    pub session_id: String,
    pub parent_job_id: Option<String>,
    pub branch: Option<String>,
    pub agent_config_id: String,
    pub project_id: String,
    pub issue_id: Option<String>,
    pub execution_id: Option<String>,
    pub description: String,
    pub model: Option<String>,
    pub selection: Option<crate::models::ModelSelection>,
    pub base_commit: Option<String>,
    pub output_contract: Option<String>,
    pub label: Option<String>,
    pub phase: Option<String>,
    pub parent_tool_use_id: Option<String>,
    pub task_index: Option<i32>,
    pub now: i32,
}

#[doc(hidden)]
pub async fn insert_child_job_session_run(
    db: Arc<LocalDb>,
    input: ChildInsert,
) -> Result<(), String> {
    let seed_db = db.clone();
    let seed_job_id = input.job_id.clone();
    db.write(|conn| {
        let input = ChildInsert {
            job_id: input.job_id.clone(),
            run_id: input.run_id.clone(),
            session_id: input.session_id.clone(),
            parent_job_id: input.parent_job_id.clone(),
            branch: input.branch.clone(),
            agent_config_id: input.agent_config_id.clone(),
            project_id: input.project_id.clone(),
            issue_id: input.issue_id.clone(),
            execution_id: input.execution_id.clone(),
            description: input.description.clone(),
            model: input.model.clone(),
            selection: input.selection.clone(),
            base_commit: input.base_commit.clone(),
            output_contract: input.output_contract.clone(),
            label: input.label.clone(),
            phase: input.phase.clone(),
            parent_tool_use_id: input.parent_tool_use_id.clone(),
            task_index: input.task_index,
            now: input.now,
        };
        Box::pin(async move {
            let uri_segment_base = crate::node_segments::task_segment_base(
                None,
                Some(input.description.as_str()),
                Some(input.agent_config_id.as_str()),
            );
            let (uri_segment, pack_anchor) = match input.parent_job_id.as_deref() {
                Some(parent_job_id) => (
                    crate::node_segments::allocate_child_task_segment(
                        conn,
                        parent_job_id,
                        &uri_segment_base,
                    )
                    .await?,
                    parent_pack_anchor_conn(conn, parent_job_id).await?,
                ),
                None => {
                    let issue_id = input.issue_id.as_deref().ok_or_else(|| {
                        DbError::internal("top-level child job requires an issue_id")
                    })?;
                    let execution_id = input.execution_id.as_deref().ok_or_else(|| {
                        DbError::internal("top-level child job requires an execution_id")
                    })?;
                    (
                        crate::node_segments::allocate_top_level_segment(
                            conn,
                            issue_id,
                            execution_id,
                            &uri_segment_base,
                        )
                        .await?,
                        input.base_commit.clone(),
                    )
                }
            };

            // WHY: Thread job listings key on thread_id, not the parent job chain.
            let thread_id = match input.parent_job_id.as_deref() {
                Some(parent) => crate::threads::inherited_thread_id_conn(conn, parent).await?,
                None => None,
            };

            conn.execute(
                "INSERT INTO jobs(
                    id, execution_id, recipe_node_id, parent_job_id,
                    branch, base_commit, current_session_id, resume_session_id,
                    status, agent_config_id, issue_id, project_id, task_description,
                    created_at, updated_at, completed_at, parent_tool_use_id, task_index,
                    started_at, model, node_name, base_branch, current_turn_id, uri_segment,
                    pack_anchor, output_contract, thread_id
                )
                VALUES (
                    ?1, ?2, NULL, ?3,
                    ?4, ?5, ?6, NULL,
                    'running', ?7, ?8, ?9, ?10,
                    ?11, ?11, NULL, ?12, ?13,
                    ?11, ?14, NULL, NULL, NULL, ?15,
                    ?16, ?17, ?18
                )",
                params![
                    input.job_id.as_str(),
                    input.execution_id.as_deref(),
                    input.parent_job_id.as_deref(),
                    input.branch.as_deref(),
                    input.base_commit.as_deref(),
                    input.session_id.as_str(),
                    input.agent_config_id.as_str(),
                    input.issue_id.as_deref(),
                    input.project_id.as_str(),
                    input.description.as_str(),
                    input.now,
                    input.parent_tool_use_id.as_deref(),
                    input.task_index,
                    input.model.as_deref(),
                    uri_segment.as_str(),
                    pack_anchor.as_deref(),
                    input.output_contract.as_deref(),
                    thread_id.as_deref(),
                ],
            )
            .await
            .map_err(|e| DbError::internal(format!("Failed to create child job: {e}")))?;

            let session_backend = crate::backends::effective_backend_name(
                input.selection.as_ref(),
                input.model.as_deref(),
            )
            .unwrap_or_else(|| crate::backends::CLAUDE_FAMILY_BACKEND.to_string());
            insert_session_conn(
                conn,
                &input.session_id,
                Some(input.job_id.as_str()),
                None,
                &session_backend,
                input.now,
            )
            .await?;

            conn.execute(
                "INSERT INTO runs(
                    id, issue_id, project_id, job_id, chat_id, status, session_id,
                    error_message, started_at, exited_at, created_at, updated_at,
                    exit_reason, start_mode, label, phase
                )
                VALUES (?1, ?2, ?3, ?4, NULL, 'starting', ?5, NULL, ?6, NULL, ?6, ?6, NULL, 'fresh', ?7, ?8)",
                params![
                    input.run_id.as_str(),
                    input.issue_id.as_deref(),
                    Some(input.project_id.as_str()),
                    Some(input.job_id.as_str()),
                    Some(input.session_id.as_str()),
                    input.now,
                    input.label.as_deref(),
                    input.phase.as_deref(),
                ],
            )
            .await
            .map_err(|e| DbError::internal(format!("Failed to create run: {e}")))?;
            Ok(())
        })
    })
    .await
    .map_err(|e| e.to_string())?;
    crate::execution::resolution_cleanups::note_acquisition_logged(&seed_db, &seed_job_id).await;
    crate::orchestrator::wakes::seed_default_job_subscriptions(&seed_db, &seed_job_id).await?;
    Ok(())
}

#[doc(hidden)]
pub async fn insert_child_with_agent_snapshot(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    input: ChildInsert,
) -> Result<Option<String>, String> {
    let Some(execution_id) = input.execution_id.clone() else {
        let job_id = input.job_id.clone();
        insert_child_job_session_run(db.clone(), input).await?;
        let job = load_job(db, job_id, "Child job not found").await?;
        return ensure_host_agent_snapshot(orch, &job, SnapshotFreshness::Frozen).await;
    };
    ensure_execution_agent_snapshot(
        orch,
        &execution_id,
        &input.agent_config_id,
        input.model.as_deref(),
        input.selection.as_ref(),
        &input.project_id,
        SnapshotFreshness::Frozen,
    )
    .await
    .map_err(|error| {
        format!(
            "agent '{}' could not be added to the execution snapshot its fence resolves through: {error}",
            input.agent_config_id
        )
    })?;
    insert_child_job_session_run(db, input).await?;
    Ok(Some(execution_id))
}
