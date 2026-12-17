//! Single-database resolvers for the execution layer.
//!
//! All execution entities (executions, jobs, runs, turns, sessions, transcripts,
//! queued messages, action runs, permission requests, prompts, projects) live in
//! the single authoritative database owned by [`DbState`].

use std::sync::Arc;

use crate::db::DbState;
use crate::error::CairnError;
use crate::storage::LocalDb;

/// Resolve the authoritative database for an entity id.
pub async fn routing_db_for_id(dbs: &DbState, _id: &str) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

/// The database that owns this execution.
pub async fn owning_db_for_execution(
    dbs: &DbState,
    _execution_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

/// The database that owns this job.
pub async fn owning_db_for_job(dbs: &DbState, _job_id: &str) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

/// The database that owns this run.
pub async fn owning_db_for_run(dbs: &DbState, _run_id: &str) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

/// The database that owns this turn.
pub(crate) async fn owning_db_for_turn(
    dbs: &DbState,
    _turn_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

/// The database that owns this queued message.
pub async fn owning_db_for_queued_message(
    dbs: &DbState,
    _message_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

/// The database that owns this action run.
pub async fn owning_db_for_action_run(
    dbs: &DbState,
    _action_run_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

/// The database that owns sub-agent child jobs spawned by `parent_tool_use_id`.
pub async fn owning_db_for_parent_tool_use(
    dbs: &DbState,
    _parent_tool_use_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

/// The database that owns this session.
pub async fn owning_db_for_session(
    dbs: &DbState,
    _session_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

/// The database that owns this transcript event.
pub async fn owning_db_for_event(
    dbs: &DbState,
    _event_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

/// The database that owns this permission request.
pub async fn owning_db_for_permission_request(
    dbs: &DbState,
    _request_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

/// The database that owns this ask_user prompt.
pub async fn owning_db_for_prompt(
    dbs: &DbState,
    _prompt_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

/// The database that owns a project.
pub async fn owning_db_for_project(
    dbs: &DbState,
    _project_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}
