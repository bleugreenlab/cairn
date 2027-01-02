use super::run_query_db;
use cairn_db::error::CairnError;
use cairn_db::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::{params, Row};
use cairn_domain::{Prompt, Run, RunStatus};
use std::sync::Arc;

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

pub const RUN_COLUMNS: &str = "id, issue_id, project_id, job_id, status, session_id, error_message,
    started_at, exited_at, created_at, updated_at, chat_id, exit_reason, start_mode";

const PROMPT_COLUMNS: &str = "id, run_id, questions, response, created_at, answered_at, turn_id, resolution_id, resolution_surface, resolution_provider, resolution_conversation, resolution_actor, tool_use_id";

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
