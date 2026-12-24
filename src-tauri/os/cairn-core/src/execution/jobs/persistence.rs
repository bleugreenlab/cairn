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

pub(super) async fn update_job_coordinate(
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

pub(super) async fn load_session_optional(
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

pub(super) async fn load_last_event_time_for_session(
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
    pub(super) account_id: Option<String>,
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

pub(super) async fn prepare_session(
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
                    resolve_prepare_session_start_conn(conn, &job, &session, &backend).await;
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

pub(super) struct RunInsert {
    pub(super) run_id: String,
    pub(super) issue_id: Option<String>,
    pub(super) project_id: Option<String>,
    pub(super) job_id: Option<String>,
    pub(super) status: String,
    pub(super) session_id: Option<String>,
    pub(super) started_at: Option<i32>,
    pub(super) created_at: i32,
    pub(super) updated_at: i32,
    pub(super) start_mode: Option<String>,
    pub(super) warn_existing_active: bool,
}

pub(super) async fn insert_run(db: Arc<LocalDb>, input: RunInsert) -> Result<i64, String> {
    let existing_active = db
        .write(|conn| {
            let input = RunInsert {
                run_id: input.run_id.clone(),
                issue_id: input.issue_id.clone(),
                project_id: input.project_id.clone(),
                job_id: input.job_id.clone(),
                status: input.status.clone(),
                session_id: input.session_id.clone(),
                started_at: input.started_at,
                created_at: input.created_at,
                updated_at: input.updated_at,
                start_mode: input.start_mode.clone(),
                warn_existing_active: input.warn_existing_active,
            };
            Box::pin(async move {
                let existing_active = if input.warn_existing_active {
                    if let Some(job_id) = input.job_id.as_deref() {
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
                    } else {
                        0
                    }
                } else {
                    0
                };

                insert_run_conn(conn, &input).await?;
                Ok(existing_active)
            })
        })
        .await
        .map_err(|e| db_error("Failed to create run", e))?;
    Ok(existing_active)
}

pub(super) async fn insert_run_conn(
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

pub(super) async fn load_run(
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

pub(crate) struct ChildInsert {
    pub(crate) job_id: String,
    pub(crate) run_id: String,
    pub(crate) session_id: String,
    pub(crate) parent_job_id: Option<String>,
    pub(crate) branch: Option<String>,
    pub(crate) agent_config_id: String,
    pub(crate) project_id: String,
    pub(crate) issue_id: Option<String>,
    pub(crate) execution_id: Option<String>,
    pub(crate) description: String,
    pub(crate) model: Option<String>,
    pub(crate) selection: Option<crate::models::ModelSelection>,
    pub(crate) base_commit: Option<String>,
    pub(crate) output_contract: Option<String>,
    pub(crate) label: Option<String>,
    pub(crate) phase: Option<String>,
    pub(crate) parent_tool_use_id: Option<String>,
    pub(crate) task_index: Option<i32>,
    pub(crate) now: i32,
}

pub(crate) async fn insert_child_job_session_run(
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

pub(crate) async fn insert_child_with_agent_snapshot(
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

#[cfg(test)]
mod prepare_session_tests {
    use super::*;
    use cairn_core_base::storage::migrated_test_db;

    #[tokio::test(flavor = "current_thread")]
    async fn prepare_session_backfills_current_session_id_for_sessionless_job() {
        let db = Arc::new(migrated_test_db("prepare-session-backfill.db").await);
        db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj', 'default', 'Project', 'prj', '/repo', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
             VALUES ('iss', 'proj', 1, 'Issue', 'active', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, model, created_at, updated_at)
             VALUES ('job', 'proj', 'iss', 'running', 'gemini-4-neon', 1, 1);
            ",
        )
        .await
        .unwrap();

        let job = load_job(db.clone(), "job".to_string(), "load job")
            .await
            .unwrap();

        let selection = crate::models::ModelSelection::new("agy", Model::new("gemini-4-neon"));
        let (session_id, session_start, run_start_mode) =
            prepare_session(db.clone(), "job".to_string(), job, Some(selection), 2)
                .await
                .unwrap();

        assert_eq!(run_start_mode, "fresh");
        assert!(matches!(
            session_start,
            crate::backends::SessionStart::New { session_id: ref id } if id == &session_id
        ));

        let reloaded = load_job(db.clone(), "job".to_string(), "reload job")
            .await
            .unwrap();
        assert_eq!(
            reloaded.current_session_id.as_deref(),
            Some(session_id.as_str())
        );

        let stored_session = load_session_optional(db, session_id.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored_session.backend, "agy");
        assert_eq!(stored_session.job_id.as_deref(), Some("job"));
        assert_eq!(stored_session.id, session_id);
    }
}

#[cfg(test)]
mod pack_anchor_tests {
    use super::*;
    use cairn_core_base::storage::migrated_test_db;

    const ROOT_SHA: &str = "1111111111111111111111111111111111111111";
    const P2_SHA: &str = "2222222222222222222222222222222222222222";
    const CHILD_SHA: &str = "3333333333333333333333333333333333333333";
    const DEFAULT_SHA: &str = "4444444444444444444444444444444444444444";

    async fn job_anchors(db: &LocalDb, job_id: &str) -> (Option<String>, Option<String>) {
        let job_id = job_id.to_string();
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT base_commit, pack_anchor FROM jobs WHERE id = ?1",
                        (job_id.as_str(),),
                    )
                    .await?;
                let row = rows
                    .next()
                    .await?
                    .ok_or_else(|| DbError::Row(format!("job not found: {job_id}")))?;
                Ok((row.opt_text(0)?, row.opt_text(1)?))
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn default_branch_job_anchors_on_its_own_base_commit() {
        let db = Arc::new(migrated_test_db("pack-anchor-default.db").await);
        db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('proj', 'default', 'Project', 'prj', '/repo', 'main', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
             VALUES ('iss', 'proj', 1, 'Top-level', 'active', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, base_branch, created_at, updated_at)
             VALUES ('job', 'proj', 'iss', 'pending', 'main', 1, 1);
            ",
        )
        .await
        .unwrap();

        update_job_coordinate(
            db.clone(),
            "job".to_string(),
            Some("agent/job".to_string()),
            Some(DEFAULT_SHA.to_string()),
            2,
        )
        .await
        .unwrap();

        let (base_commit, pack_anchor) = job_anchors(&db, "job").await;
        assert_eq!(base_commit.as_deref(), Some(DEFAULT_SHA));
        assert_eq!(pack_anchor.as_deref(), Some(DEFAULT_SHA));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn child_issue_job_inherits_parent_pack_anchor() {
        let db = Arc::new(migrated_test_db("pack-anchor-child.db").await);
        db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('proj', 'default', 'Project', 'prj', '/repo', 'main', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
             VALUES ('parent', 'proj', 1, 'Parent', 'active', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, parent_issue_id, created_at, updated_at)
             VALUES ('child', 'proj', 2, 'Child', 'active', 'parent', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, branch, created_at, updated_at)
             VALUES ('job-parent', 'proj', 'parent', 'running', 'agent/parent-int', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, base_branch, created_at, updated_at)
             VALUES ('job-child', 'proj', 'child', 'pending', 'agent/parent-int', 1, 1);
            ",
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET base_commit = ?1, pack_anchor = ?1 WHERE id = 'job-parent'",
            params![ROOT_SHA],
        )
        .await
        .unwrap();

        update_job_coordinate(
            db.clone(),
            "job-child".to_string(),
            Some("agent/child-int".to_string()),
            Some(CHILD_SHA.to_string()),
            2,
        )
        .await
        .unwrap();

        let (base_commit, pack_anchor) = job_anchors(&db, "job-child").await;
        assert_eq!(base_commit.as_deref(), Some(CHILD_SHA));
        assert_eq!(pack_anchor.as_deref(), Some(ROOT_SHA));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn thread_child_job_anchors_on_its_own_base_commit() {
        let db = Arc::new(migrated_test_db("pack-anchor-thread-child.db").await);
        db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('proj', 'default', 'Project', 'prj', '/repo', 'main', 1, 1);
            INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
             VALUES ('thread', 'proj', 'thread', 'active', 'none', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, parent_thread_id, created_at, updated_at)
             VALUES ('child', 'proj', 2, 'Child', 'active', 'thread', 1, 1);
            INSERT INTO jobs (id, project_id, thread_id, status, branch, created_at, updated_at)
             VALUES ('job-thread', 'proj', 'thread', 'running', 'agent/thread-int', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, base_branch, created_at, updated_at)
             VALUES ('job-child', 'proj', 'child', 'pending', 'main', 1, 1);
            ",
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET base_commit = ?1, pack_anchor = ?1 WHERE id = 'job-thread'",
            params![ROOT_SHA],
        )
        .await
        .unwrap();

        update_job_coordinate(
            db.clone(),
            "job-child".to_string(),
            Some("agent/child-int".to_string()),
            Some(CHILD_SHA.to_string()),
            2,
        )
        .await
        .unwrap();

        let (base_commit, pack_anchor) = job_anchors(&db, "job-child").await;
        assert_eq!(base_commit.as_deref(), Some(CHILD_SHA));
        assert_eq!(
            pack_anchor.as_deref(),
            Some(CHILD_SHA),
            "a thread's child must not borrow the thread's anchor"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_child_task_spawns_when_its_parent_recorded_no_base_commit() {
        let db = Arc::new(migrated_test_db("child-insert-null-base.db").await);
        db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('proj', 'default', 'Project', 'prj', '/repo', 'main', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
             VALUES ('iss', 'proj', 1, 'Issue', 'active', 1, 1);
            INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec', 'recipe', 'iss', 'proj', 'running', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, execution_id, status, branch, created_at, updated_at)
             VALUES ('job-parent', 'proj', 'iss', 'exec', 'running', 'agent/parent', 1, 1);
            ",
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET base_commit = NULL, pack_anchor = ?1 WHERE id = 'job-parent'",
            params![ROOT_SHA],
        )
        .await
        .unwrap();

        insert_child_job_session_run(
            db.clone(),
            ChildInsert {
                job_id: "job-child".to_string(),
                run_id: "run-child".to_string(),
                session_id: "session-child".to_string(),
                parent_job_id: Some("job-parent".to_string()),
                branch: Some("agent/parent".to_string()),
                agent_config_id: "explore".to_string(),
                project_id: "proj".to_string(),
                issue_id: Some("iss".to_string()),
                execution_id: Some("exec".to_string()),
                description: "map the parser".to_string(),
                model: None,
                selection: None,
                base_commit: None,
                output_contract: None,
                label: None,
                phase: None,
                parent_tool_use_id: None,
                task_index: None,
                now: 2,
            },
        )
        .await
        .expect("an unrecorded parent base is not a reason to refuse a task spawn");

        let (base_commit, pack_anchor) = job_anchors(&db, "job-child").await;
        assert_eq!(base_commit, None, "the child records what the parent had");
        assert_eq!(
            pack_anchor.as_deref(),
            Some(ROOT_SHA),
            "the archival lineage comes from the parent's anchor, not its base"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn child_of_a_child_inherits_durable_root_anchor() {
        let db = Arc::new(migrated_test_db("pack-anchor-nested.db").await);
        db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('proj', 'default', 'Project', 'prj', '/repo', 'main', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
             VALUES ('gp', 'proj', 1, 'Grandparent', 'active', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, parent_issue_id, created_at, updated_at)
             VALUES ('p2', 'proj', 2, 'Parent', 'active', 'gp', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, parent_issue_id, created_at, updated_at)
             VALUES ('c', 'proj', 3, 'Child', 'active', 'p2', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, branch, created_at, updated_at)
             VALUES ('job-gp', 'proj', 'gp', 'running', 'agent/gp-int', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, branch, base_branch, created_at, updated_at)
             VALUES ('job-p2', 'proj', 'p2', 'running', 'agent/p2-int', 'agent/gp-int', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, base_branch, created_at, updated_at)
             VALUES ('job-c', 'proj', 'c', 'pending', 'agent/p2-int', 1, 1);
            ",
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET base_commit = ?1, pack_anchor = ?1 WHERE id = 'job-gp'",
            params![ROOT_SHA],
        )
        .await
        .unwrap();

        update_job_coordinate(
            db.clone(),
            "job-p2".to_string(),
            Some("agent/p2-int".to_string()),
            Some(P2_SHA.to_string()),
            2,
        )
        .await
        .unwrap();
        let (_, p2_anchor) = job_anchors(&db, "job-p2").await;
        assert_eq!(p2_anchor.as_deref(), Some(ROOT_SHA));

        update_job_coordinate(
            db.clone(),
            "job-c".to_string(),
            Some("agent/c-int".to_string()),
            Some(CHILD_SHA.to_string()),
            3,
        )
        .await
        .unwrap();
        let (base_commit, c_anchor) = job_anchors(&db, "job-c").await;
        assert_eq!(base_commit.as_deref(), Some(CHILD_SHA));
        assert_eq!(c_anchor.as_deref(), Some(ROOT_SHA));
    }
}

#[cfg(test)]
mod load_run_tests {
    use super::*;
    use crate::models::RunStartMode;
    use cairn_core_base::storage::migrated_test_db;

    #[tokio::test(flavor = "current_thread")]
    async fn load_run_parses_against_post_0081_schema() {
        let db = Arc::new(migrated_test_db("load-run-post-0081.db").await);
        db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj-1', 'default', 'Project', 'prj', '/repo', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
             VALUES ('iss-1', 'proj-1', 1, 'Issue', 'active', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, created_at, updated_at)
             VALUES ('job-1', 'proj-1', 'iss-1', 'running', 1, 1);
            INSERT INTO runs (
                id, issue_id, project_id, job_id, status, session_id,
                error_message, started_at, exited_at, created_at, updated_at,
                chat_id, exit_reason, start_mode
            )
            VALUES (
                'run-1', 'iss-1', 'proj-1', 'job-1', 'live', 'sess-1',
                NULL, 10, NULL, 1, 2,
                'chat-1', 'completed', 'resume'
            );
            ",
        )
        .await
        .unwrap();

        let run = load_run(db, "run-1".to_string(), "load run")
            .await
            .expect("load_run must parse the post-0081 runs projection");

        assert_eq!(run.id, "run-1");
        assert_eq!(run.issue_id.as_deref(), Some("iss-1"));
        assert_eq!(run.project_id.as_deref(), Some("proj-1"));
        assert_eq!(run.job_id.as_deref(), Some("job-1"));
        assert_eq!(run.status, RunStatus::Live);
        assert_eq!(run.session_id.as_deref(), Some("sess-1"));
        assert_eq!(run.started_at, Some(10));
        assert_eq!(run.created_at, 1);
        assert_eq!(run.updated_at, 2);
        assert_eq!(run.chat_id.as_deref(), Some("chat-1"));
        assert_eq!(run.exit_reason.as_deref(), Some("completed"));
        assert_eq!(run.start_mode, Some(RunStartMode::Resume));
    }
}

#[cfg(test)]
mod child_agent_snapshot_tests {
    use super::*;
    use crate::authorization::fence::fence_policy_for_run;
    use crate::models::{Fence, RecipeSnapshot, RecipeTrigger, TriggerContext, TriggerType};
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{migrated_test_db, SearchIndex};

    const BRANCH: &str = "agent/p-1-builder-0";

    fn agent(name: &str, fence: &str) -> String {
        format!(
            "---\nname: {name}\ndescription: test agent\ntools: mcp__cairn__read, mcp__cairn__run\nmodels: [lg]\nfence: {fence}\n---\n\nDo the work.\n"
        )
    }

    struct Fixture {
        _temp: tempfile::TempDir,
        db: Arc<LocalDb>,
        orch: Orchestrator,
    }

    async fn fixture(name: &str) -> Fixture {
        let temp = tempfile::tempdir().unwrap();
        let config_dir = temp.path().join("config");
        let agents_dir = config_dir.join("agents");
        std::fs::create_dir_all(&agents_dir).unwrap();
        for (id, name, fence) in [
            ("build", "Build", "ask"),
            ("thread", "Thread", "allow"),
            ("rescuer", "Rescuer", "allow"),
            ("auditor", "Auditor", "deny"),
        ] {
            std::fs::write(agents_dir.join(format!("{id}.md")), agent(name, fence)).unwrap();
        }

        let db = Arc::new(migrated_test_db(name).await);
        let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(db.clone(), search)),
            Arc::new(TestServicesBuilder::new().build()),
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .provider_test_keys()
        .build();
        for sql in [
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'p', '/tmp/p', 1, 1)",
            "INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
             VALUES ('t', 'p', 'general', 'active', 1, 1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
        Fixture {
            _temp: temp,
            db,
            orch,
        }
    }

    async fn seed_builder(fx: &Fixture) {
        let snapshot = ExecutionSnapshot::new(
            RecipeSnapshot {
                id: "r".into(),
                name: "R".into(),
                description: None,
                trigger: RecipeTrigger::Manual,
                nodes: vec![],
                edges: vec![],
            },
            HashMap::new(),
            HashMap::new(),
            TriggerContext {
                issue_id: Some("i".into()),
                project_id: "p".into(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        )
        .to_json()
        .unwrap();
        fx.db
            .execute(
                "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                 VALUES ('i', 'p', 1, 'T', 'active', 1, 1)",
                (),
            )
            .await
            .unwrap();
        fx.db
            .execute(
                "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
                 VALUES ('e', 'r', 'i', 'p', 'running', 1, 1, ?1)",
                params![snapshot.as_str()],
            )
            .await
            .unwrap();
        fx.db
            .execute(
                "INSERT INTO jobs (id, execution_id, agent_config_id, issue_id, project_id, node_name,
                    status, uri_segment, branch, base_commit, created_at, updated_at)
                 VALUES ('b', 'e', 'build', 'i', 'p', 'builder', 'running', 'builder', ?1, 'base', 1, 1)",
                params![BRANCH],
            )
            .await
            .unwrap();
        fx.db
            .execute(
                "INSERT INTO runs (id, project_id, issue_id, job_id, status, created_at, updated_at, start_mode)
                 VALUES ('b-run', 'p', 'i', 'b', 'live', 1, 1, 'resume')",
                (),
            )
            .await
            .unwrap();
        let builder = load_job(fx.db.clone(), "b".into(), "builder")
            .await
            .unwrap();
        ensure_host_agent_snapshot(&fx.orch, &builder, SnapshotFreshness::Frozen)
            .await
            .unwrap();
    }

    async fn seed_thread(fx: &Fixture) -> String {
        for sql in [
            "INSERT INTO jobs (id, thread_id, project_id, status, agent_config_id, current_session_id,
                node_name, uri_segment, created_at, updated_at)
             VALUES ('ts', 't', 'p', 'idle', 'thread', 'ts-session', 'thread', 'thread', 1, 1)",
            "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES ('ts-session', 'ts', 'claude', 'open', 1, 1, 1)",
            "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at, start_mode)
             VALUES ('ts-run', 'p', 'ts', 'live', 1, 1, 'resume')",
        ] {
            fx.db.execute(sql, ()).await.unwrap();
        }
        let thread = load_job(fx.db.clone(), "ts".into(), "thread")
            .await
            .unwrap();
        ensure_host_agent_snapshot(&fx.orch, &thread, SnapshotFreshness::for_job(&thread))
            .await
            .unwrap()
            .expect("a thread host")
    }

    fn child(
        job_id: &str,
        parent: &str,
        execution_id: Option<&str>,
        issue_id: Option<&str>,
        branch: Option<&str>,
        agent: &str,
    ) -> ChildInsert {
        ChildInsert {
            job_id: job_id.into(),
            run_id: format!("{job_id}-run"),
            session_id: format!("{job_id}-session"),
            parent_job_id: Some(parent.into()),
            branch: branch.map(Into::into),
            agent_config_id: agent.into(),
            project_id: "p".into(),
            issue_id: issue_id.map(Into::into),
            execution_id: execution_id.map(Into::into),
            description: format!("{agent} task"),
            model: None,
            selection: None,
            base_commit: Some("base".into()),
            output_contract: None,
            label: None,
            phase: None,
            parent_tool_use_id: None,
            task_index: None,
            now: 1,
        }
    }

    async fn assert_child_task_and_call_sessions_keep_the_selected_backend(fx: &Fixture) {
        std::fs::write(
            fx.orch.config_dir.join("settings.yaml"),
            "enabledProviders: [codex]\nprivateDedicatedProcessCapacity: 1\n",
        )
        .unwrap();
        fx.db.execute_script(
            "INSERT INTO runtime_admission_requests(
                request_id,workspace_key,resource_lane,launch_key,claim_json,priority,
                enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at
             ) VALUES(
                'blocker','private-runtime','lane','ordinary:blocker',
                '{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,
                1,'active','ordinary-session-promoter',1,9999999999,1,1
             );",
        ).await.unwrap();
        for id in ["agent", "review"] {
            std::fs::write(
                fx.orch.config_dir.join("agents").join(format!("{id}.md")),
                format!(
                    "---\nname: {id}\ndescription: A test role\n---\nUse the supplied prompt.\n"
                ),
            )
            .unwrap();
        }
        let allotment =
            || Some(cairn_config::allotment::parse_allotment(&["codex/gpt-5.6-sol"]).unwrap());
        let task = crate::execution::jobs::create_child_task(
            &fx.orch,
            CreateChildTaskInput {
                parent_job_id: "b".into(),
                description: "Selected backend task".into(),
                prompt: "Inspect the parser".into(),
                subagent_type: "Lead Builder".into(),
                models: allotment(),
            },
        )
        .expect("the task is created and queued without launching a provider");
        assert_eq!(
            task.launch_adjustment.as_deref(),
            Some("Adjusted: agent 'Lead Builder' now runs as 'agent'.")
        );
        let (call, adjustment) = crate::execution::jobs::prepare_call_run(
            &fx.orch,
            CreateCallRunInput {
                parent_job_id: "b".into(),
                execution_id: Some("e".into()),
                subagent_type: "PR Review".into(),
                description: "Selected backend call".into(),
                prompt: "Inspect the parser".into(),
                models: allotment(),
                output_contract: crate::models::DelegatedOutputContract {
                    schema_type: OutputSchema::Preset("return".into()),
                    tool_name: None,
                    description: None,
                },
                branch_policy: CallBranchPolicy::None,
                label: None,
                phase: None,
                parent_tool_use_id: None,
                task_index: None,
                workflow_journal_link: None,
            },
        )
        .expect("the call is prepared without launching a provider");
        assert_eq!(
            adjustment.as_deref(),
            Some("Adjusted: agent 'PR Review' now runs as 'review'.")
        );
        assert_eq!(
            call.agent_config.selection.as_ref(),
            Some(&crate::models::ModelSelection::new(
                "codex",
                Model::new("gpt-5.6-sol")
            ))
        );
        for (job_id, agent) in [(task.job_id, "agent"), (call.job_id, "review")] {
            let job = load_job(fx.db.clone(), job_id, "created child")
                .await
                .unwrap();
            assert_eq!(job.agent_config_id.as_deref(), Some(agent));
            assert_eq!(job.model.as_deref(), Some("gpt-5.6-sol"));
            let session = load_session_optional(
                fx.db.clone(),
                job.current_session_id.expect("creation binds a session"),
            )
            .await
            .unwrap()
            .expect("the session exists");
            assert_eq!(session.backend, "codex");
            let spawning_backend = crate::backends::effective_backend_name(
                Some(&crate::models::ModelSelection::new(
                    "codex",
                    Model::new("gpt-5.6-sol"),
                )),
                job.model.as_deref(),
            )
            .unwrap();
            assert!(session.backend.eq_ignore_ascii_case(&spawning_backend));
        }

        for (backend, model) in [
            ("claude", "sonnet"),
            ("codex", "gpt-5"),
            ("openrouter", "gpt-5"),
            ("agy", "gemini-4-neon"),
        ] {
            let job_id = format!("selected-{backend}");
            let mut input = child(&job_id, "b", Some("e"), Some("i"), Some(BRANCH), "rescuer");
            input.model = Some(model.into());
            input.selection = Some(crate::models::ModelSelection::new(
                backend,
                Model::new(model),
            ));
            let spawning_backend =
                crate::backends::effective_backend_name(input.selection.as_ref(), Some(model))
                    .unwrap();
            insert_child_job_session_run(fx.db.clone(), input)
                .await
                .unwrap();
            let session = load_session_optional(fx.db.clone(), format!("{job_id}-session"))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(session.backend, backend);
            assert!(session.backend.eq_ignore_ascii_case(&spawning_backend));
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_under_a_builder_resolves_its_own_agents_fence() {
        let fx = fixture("child-snapshot-builder.db").await;
        seed_builder(&fx).await;

        insert_child_job_session_run(
            fx.db.clone(),
            child("bare", "b", Some("e"), Some("i"), Some(BRANCH), "rescuer"),
        )
        .await
        .unwrap();
        fence_policy_for_run(&fx.orch, "bare-run")
            .await
            .expect_err("no snapshot names the bare child's agent");

        let settled = insert_child_with_agent_snapshot(
            &fx.orch,
            fx.db.clone(),
            child("c", "b", Some("e"), Some("i"), Some(BRANCH), "rescuer"),
        )
        .await
        .unwrap();

        assert_eq!(
            settled.as_deref(),
            Some("e"),
            "the child shares its builder's execution"
        );
        assert_eq!(
            fence_policy_for_run(&fx.orch, "c-run").await,
            Ok(Fence::Allow)
        );
        assert_eq!(
            fence_policy_for_run(&fx.orch, "b-run").await,
            Ok(Fence::Ask),
            "adding the child's agent must not disturb the builder's own entry"
        );
        assert_child_task_and_call_sessions_keep_the_selected_backend(&fx).await;
    }

    #[tokio::test]
    async fn a_child_under_a_thread_keeps_a_fence_narrower_than_the_threads() {
        let fx = fixture("child-snapshot-thread.db").await;
        let host = seed_thread(&fx).await;

        let settled = insert_child_with_agent_snapshot(
            &fx.orch,
            fx.db.clone(),
            child("c", "ts", Some(&host), None, None, "auditor"),
        )
        .await
        .unwrap();

        assert_eq!(
            settled.as_deref(),
            Some(host.as_str()),
            "the child shares its thread's host"
        );
        assert_eq!(
            fence_policy_for_run(&fx.orch, "c-run").await,
            Ok(Fence::Deny),
            "a child whose own agent is narrower than its thread's stays narrowed"
        );
        assert_eq!(
            fence_policy_for_run(&fx.orch, "ts-run").await,
            Ok(Fence::Allow)
        );
    }

    #[tokio::test]
    async fn a_child_whose_agent_cannot_be_snapshotted_is_never_created() {
        let fx = fixture("child-snapshot-unresolvable.db").await;
        seed_builder(&fx).await;

        insert_child_with_agent_snapshot(
            &fx.orch,
            fx.db.clone(),
            child("c", "b", Some("e"), Some("i"), Some(BRANCH), "ghost"),
        )
        .await
        .expect_err("an agent with no definition has nothing to snapshot");

        for (sql, id) in [
            ("SELECT status FROM jobs WHERE id = ?1", "c"),
            ("SELECT status FROM runs WHERE id = ?1", "c-run"),
        ] {
            assert_eq!(
                fx.db.query_opt_text(sql, params![id]).await.unwrap(),
                None,
                "a refused child leaves no row behind"
            );
        }
    }
}

#[cfg(test)]
mod archived_clock_tests {
    use super::*;
    use cairn_core_base::storage::history_pack::testing::{
        archive_for_test, publish_for_test, resolve_fixture_issue, seed_fixture_execution,
    };
    use cairn_core_base::storage::migrated_test_db;

    #[tokio::test]
    async fn an_archived_session_keeps_its_clocks() {
        let db = Arc::new(migrated_test_db("archived-session-clocks").await);
        seed_fixture_execution(&db, "archived-session-clocks").await;
        resolve_fixture_issue(&db, 1).await;
        db.execute(
            "UPDATE runs SET account_id = 'acct-a' WHERE id = 'run-1'",
            (),
        )
        .await
        .unwrap();
        publish_for_test(&db, "exec-1").await;
        let clocks = || async {
            let mut out = Vec::new();
            for session in ["sess-1", "sess-2"] {
                out.push((
                    load_last_event_time_for_session(db.clone(), session.into())
                        .await
                        .unwrap(),
                    load_last_provider_request_for_session(db.clone(), session.into())
                        .await
                        .unwrap(),
                ));
            }
            out
        };

        let hot = clocks().await;
        assert_eq!(hot[0].0, Some(13));
        assert_eq!(hot[1].0, Some(20));
        let request = LastProviderRequest {
            at: 10,
            account_id: Some("acct-a".into()),
        };
        assert_eq!(hot[0].1, Some(request.clone()), "the restored row's tokens");
        assert_eq!(hot[1].1, None, "run-2 never reported usage");

        archive_for_test(&db).await;
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM events", ())
                .await
                .unwrap(),
            Some(0),
            "the real evictor drained both sessions"
        );
        let archived = clocks().await;
        assert_eq!(archived[0].0, hot[0].0);
        assert_eq!(archived[1].0, hot[1].0);
        let stood_in = archived[0].1.clone().expect("an archived request is kept");
        assert_eq!(stood_in.account_id, request.account_id);
        assert!(
            stood_in.at >= request.at,
            "the catalog's newest event bounds the request from above"
        );
        assert!(
            archived[1].1.is_some(),
            "the archived run's newest event stands in for its request"
        );
    }
}

#[cfg(test)]
mod run_acquisition_tests {
    use super::*;

    #[tokio::test]
    async fn a_run_and_its_resolved_owner_note_share_the_transaction() {
        let db = cairn_core_base::storage::migrated_test_db("run-acquisition-transaction").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','p','',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i','p',1,'I','merged',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,created_at,updated_at)
               VALUES('j','p','i','complete',1,1);
             CREATE TRIGGER refuse_acquisition_note BEFORE INSERT ON resolution_cleanups
               BEGIN SELECT RAISE(ABORT, 'acquisition note refused'); END;",
        )
        .await
        .unwrap();
        let insert = || RunInsert {
            run_id: "r".into(),
            issue_id: Some("i".into()),
            project_id: Some("p".into()),
            job_id: Some("j".into()),
            status: RunStatus::Starting.to_string(),
            session_id: None,
            started_at: None,
            created_at: 1,
            updated_at: 1,
            start_mode: None,
            warn_existing_active: false,
        };
        let failed = db
            .write(|conn| {
                let input = insert();
                Box::pin(async move { insert_run_conn(conn, &input).await })
            })
            .await;
        assert!(failed.is_err(), "the acquisition note is required");
        assert_eq!(
            db.query_opt("SELECT id FROM runs WHERE id='r'", (), |row| row.text(0))
                .await
                .unwrap(),
            None,
            "a failed note rolls back the run"
        );
        db.execute_script("DROP TRIGGER refuse_acquisition_note;")
            .await
            .unwrap();
        db.write(|conn| {
            let input = insert();
            Box::pin(async move { insert_run_conn(conn, &input).await })
        })
        .await
        .unwrap();
        assert_eq!(
            db.query_opt(
                "SELECT r.id FROM runs r JOIN resolution_cleanups c
                   ON c.kind='issue' AND c.subject_id=r.issue_id WHERE r.id='r'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap()
            .as_deref(),
            Some("r")
        );
    }
}
