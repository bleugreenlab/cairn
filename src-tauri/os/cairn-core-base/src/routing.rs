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
