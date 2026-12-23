use std::sync::Arc;

use crate::db::DbState;
use crate::storage::LocalDb;
use cairn_db::error::CairnError;

pub async fn routing_db_for_id(dbs: &DbState, _id: &str) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

pub async fn owning_db_for_execution(
    dbs: &DbState,
    _execution_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

pub async fn owning_db_for_job(dbs: &DbState, _job_id: &str) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

pub async fn owning_db_for_run(dbs: &DbState, _run_id: &str) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

pub async fn owning_db_for_turn(dbs: &DbState, _turn_id: &str) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

pub async fn owning_db_for_queued_message(
    dbs: &DbState,
    _message_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

pub async fn owning_db_for_action_run(
    dbs: &DbState,
    _action_run_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

pub async fn owning_db_for_parent_tool_use(
    dbs: &DbState,
    _parent_tool_use_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

pub async fn owning_db_for_session(
    dbs: &DbState,
    _session_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

pub async fn owning_db_for_event(
    dbs: &DbState,
    _event_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

pub async fn owning_db_for_permission_request(
    dbs: &DbState,
    _request_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

pub async fn owning_db_for_prompt(
    dbs: &DbState,
    _prompt_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

pub async fn owning_db_for_project(
    dbs: &DbState,
    _project_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobOwner {
    Thread,
    Issue,
    Unknown,
}

pub async fn job_owner(db: &LocalDb, job_id: &str) -> JobOwner {
    let job_id = job_id.to_string();
    let query_job_id = job_id.clone();
    let row = db
        .read(move |conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT execution_id, issue_id, thread_id FROM jobs WHERE id = ?1",
                        cairn_db::turso::params![query_job_id],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                Ok(Some((
                    row.get::<Option<String>>(0)?,
                    row.get::<Option<String>>(1)?,
                    row.get::<Option<String>>(2)?,
                )))
            })
        })
        .await;
    let Ok(Some((execution_id, issue_id, thread_id))) = row else {
        return JobOwner::Unknown;
    };
    classify_owner(
        execution_id.as_deref(),
        issue_id.as_deref(),
        thread_id.as_deref(),
    )
}

pub fn classify_owner(
    execution_id: Option<&str>,
    issue_id: Option<&str>,
    thread_id: Option<&str>,
) -> JobOwner {
    let issue_owned = execution_id.is_some() || issue_id.is_some();
    match (thread_id.is_some(), issue_owned) {
        (true, _) => JobOwner::Thread,
        (false, true) => JobOwner::Issue,
        (false, false) => JobOwner::Unknown,
    }
}
