mod artifacts;
mod batches;
mod chat;
mod checks;
mod dates;
mod permissions;
mod questions;
mod standing;
mod summary;
mod tasks;
mod todos;
mod waits;
mod wakes;
mod writes;

#[cfg(test)]
mod activity_tests;
#[cfg(test)]
mod artifact_format_tests;
#[cfg(test)]
mod artifact_render_tests;
#[cfg(test)]
mod chat_digest_options_tests;
#[cfg(test)]
mod coordinated_child_wakes_tests;
#[cfg(test)]
mod failed_projection_tests;
#[cfg(test)]
mod gated_artifact_tests;
#[cfg(test)]
mod history_parity_tests;
#[cfg(test)]
mod resumed_session_turn_tests;
#[cfg(test)]
mod stopped_work_tests;
#[cfg(test)]
mod task_permission_tests;
#[cfg(test)]
mod wait_artifact_tests;

#[cfg(test)]
pub(crate) use artifacts::ArtifactFormat;
pub(crate) use artifacts::{
    artifact_affordance_spec, parse_artifact_format, read_node_artifact, read_task_artifact,
    render_artifact_markdown, ArtifactCoordinates,
};
#[cfg(test)]
pub(crate) use batches::unsettled_lines;
pub(crate) use batches::{read_node_batches, run_page};
pub(crate) use chat::{
    grep_node_chat, grep_node_chat_turn, grep_task_chat, grep_task_chat_turn, load_node_chat_turn,
    load_task_chat_turn, read_node_chat, read_node_chat_event, read_node_chat_raw,
    read_node_chat_turn, read_task_chat, read_task_chat_event, read_task_chat_raw,
    read_task_chat_turn, render_job_chat_raw, reseed_verbatim_baseline_bytes,
};
pub(crate) use checks::{read_node_checks, read_task_checks};
pub(crate) use dates::{dated_artifact_rows, dated_batch_rows};
pub(crate) use permissions::{
    read_node_permission, read_node_permissions, read_task_permission, read_task_permissions,
    PermissionCard,
};
pub(crate) use questions::{question_view, read_question, read_questions, wait_for_question};
pub(crate) use standing::ended_on_cut_turn_conn;
pub(crate) use summary::{read_node, read_task};
pub(crate) use tasks::{read_node_agent_calls, read_node_tasks};
pub(crate) use todos::read_job_todos;
pub(crate) use waits::wait_for_task_artifact;
#[cfg(test)]
pub(crate) use waits::CALL_WAIT_FAILED;
pub(crate) use wakes::read_node_wakes;
#[cfg(test)]
pub(crate) use wakes::render_job_wakes;
pub(crate) use writes::{read_job_write, write_outcome, NO_WRITE_OUTCOME};

use crate::common::{find_node_job, find_task_job, read_resource, ResourceJob};

use cairn_core_base::storage::{LocalDb, TrackedConnection};
use futures_util::future::BoxFuture;

#[track_caller]
fn read_node_rows<'s, T: Send + 'static>(
    db: &'s LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    rows: impl for<'a> FnOnce(&'a TrackedConnection, &'a ResourceJob) -> BoxFuture<'a, T>
        + Send
        + 'static,
) -> impl std::future::Future<Output = Result<(ResourceJob, T), String>> + 's {
    let (project_key, node_name) = (project_key.to_owned(), node_name.to_owned());
    read_resource(db, move |conn| {
        Box::pin(async move {
            let job = find_node_job(conn, &project_key, number, exec_seq, &node_name).await?;
            let found = rows(conn, &job).await;
            Ok((job, found))
        })
    })
}

#[track_caller]
fn read_task_rows<'s, T: Send + 'static>(
    db: &'s LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: &str,
    rows: impl for<'a> FnOnce(&'a TrackedConnection, &'a ResourceJob, &'a ResourceJob) -> BoxFuture<'a, T>
        + Send
        + 'static,
) -> impl std::future::Future<Output = Result<(ResourceJob, ResourceJob, T), String>> + 's {
    let (project_key, node_name, task_name) = (
        project_key.to_owned(),
        node_name.to_owned(),
        task_name.to_owned(),
    );
    read_resource(db, move |conn| {
        Box::pin(async move {
            let (parent_job, task_job) =
                find_task_job(conn, &project_key, number, exec_seq, &node_name, &task_name).await?;
            let found = rows(conn, &parent_job, &task_job).await;
            Ok((parent_job, task_job, found))
        })
    })
}

fn format_node_timestamp(timestamp: i64) -> String {
    cairn_core::internal::clock::stamp(timestamp).unwrap_or_else(|| "Unknown".to_string())
}

async fn dormant_thread_collection(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
) -> Result<Option<String>, String> {
    if task_name.is_some()
        || !matches!(
            cairn_uri::NodeAddress::new(number, exec_seq, node_name),
            cairn_uri::NodeAddress::Thread { .. }
        )
    {
        return Ok(None);
    }
    let cairn_uri::NodeAddress::Thread { home } =
        cairn_uri::NodeAddress::new(number, exec_seq, node_name)
    else {
        return Ok(None);
    };
    if cairn_core_base::threads::address::thread_id_by_home(db, project_key, &home)
        .await
        .map_err(|error| error.to_string())?
        .is_none()
    {
        return Ok(None);
    }
    let session = cairn_core_base::jobs::queries::job_id_for_node_coordinate(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        None,
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(session.is_none().then(|| {
        cairn_core::internal::resource_support::node_owner::node_job_not_found_message(
            project_key,
            number,
            exec_seq,
            node_name,
        )
    }))
}

pub(super) fn readdressed(
    received: &str,
    canonical: &str,
) -> Option<cairn_common::adjustment::Adjustment> {
    (received != canonical).then(|| {
        cairn_common::adjustment::Adjustment::new(
            "address",
            format!("`{received}`"),
            format!("`{canonical}`"),
            "a call has one address; the older one still resolves to it",
        )
    })
}

fn resume_refusal_line(resume_error: Option<&str>) -> Option<String> {
    resume_error.map(|reason| format!("answered, but the resume was refused: {reason}"))
}

fn format_resolution_receipt(receipt: &cairn_db::models::ResolutionReceipt) -> String {
    let mut origin = receipt.surface.clone();
    if let Some(provider) = receipt.provider.as_deref() {
        origin.push_str(&format!(" via {provider}"));
    }
    if let Some(conversation) = receipt.conversation.as_deref() {
        origin.push_str(&format!(" in {conversation}"));
    }
    if let Some(actor) = receipt.actor.as_deref() {
        origin.push_str(&format!(" by {actor}"));
    }
    format!(
        "Resolved {origin} {}",
        cairn_core::internal::clock::age(receipt.resolved_at)
    )
}
