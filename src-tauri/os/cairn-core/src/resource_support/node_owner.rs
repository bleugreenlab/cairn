//! Resolving a node or task coordinate to the job that owns it.

use crate::storage::LocalDb;

/// What to say when a node coordinate resolves to no job, in the terms of
/// whoever owns it.
///
/// A thread that has never run has no session job, which is not an error but a
/// state: reads degrade to pointing at the thread overview rather than reporting
/// a missing node under issue zero.
pub fn node_job_not_found_message(
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
) -> String {
    match cairn_uri::NodeAddress::new(number, exec_seq, node_name) {
        cairn_uri::NodeAddress::Thread { home } => format!(
            "Thread '{}' has no session yet. Read {} for the thread overview.",
            home.name(),
            cairn_uri::build_thread_uri(project_key, &home)
        ),
        cairn_uri::NodeAddress::Node { .. } => {
            format!("Node '{node_name}' not found for issue {project_key}/{number}")
        }
    }
}

/// Resolve the job id a node- or task-scoped URI addresses, read-only.
///
/// `task_name: None` resolves a node job; `Some` resolves a sub-agent task job.
/// The one resolver every node-scoped READ surface shares -- todos, progress,
/// artifacts, messages, wakes, checks -- so a URI names the same job
/// whichever collection hangs off it.
///
/// A thread that has never run resolves to nothing here, reported as the
/// degradation that points at its overview. Minting the session job is a write,
/// and belongs to [`resolve_node_or_task_job_id`] alone: a read must never
/// bring into existence the thing it was asked to look at.
pub async fn resolve_node_or_task_job_id_for_read(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
) -> Result<String, String> {
    crate::jobs::queries::job_id_for_node_coordinate(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
    )
    .await
    .map_err(|error| error.to_string())?
    .ok_or_else(|| match task_name {
        Some(task_name) => match cairn_uri::NodeAddress::new(number, exec_seq, node_name) {
            cairn_uri::NodeAddress::Thread { home } => {
                format!(
                    "Task '{task_name}' not found under thread '{}'",
                    home.name()
                )
            }
            cairn_uri::NodeAddress::Node { .. } => {
                format!("Task '{task_name}' not found under node '{node_name}'")
            }
        },
        None => crate::resource_support::node_owner::node_job_not_found_message(
            project_key,
            number,
            exec_seq,
            node_name,
        ),
    })
}

/// Resolve the job id a node- or task-scoped URI addresses, for a WRITE.
///
/// Identical to [`resolve_node_or_task_job_id_for_read`] but for one asymmetry:
/// writing to a thread's own resource mints its session job when the thread has
/// never run, because that write IS the thread starting. Everything else --
/// including every task coordinate -- resolves read-only.
pub async fn resolve_node_or_task_job_id(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
) -> Result<String, String> {
    if let (cairn_uri::NodeAddress::Thread { home }, None) = (
        cairn_uri::NodeAddress::new(number, exec_seq, node_name),
        task_name,
    ) {
        let (project_key, name) = (project_key.to_string(), home.name().to_string());
        return db
            .write(move |conn| {
                let project_key = project_key.clone();
                let name = name.clone();
                Box::pin(async move {
                    let thread_id =
                        crate::threads::thread_id_for_coordinate_conn(conn, &project_key, &name)
                            .await?;
                    crate::threads::ensure_thread_session_conn(conn, &thread_id, None).await
                })
            })
            .await
            .map_err(|error| error.to_string());
    }
    resolve_node_or_task_job_id_for_read(db, project_key, number, exec_seq, node_name, task_name)
        .await
}
