use cairn_core_base::storage::LocalDb;

pub fn node_job_not_found_message(
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
) -> String {
    match cairn_uri::NodeAddress::new(number, exec_seq, node_name) {
        cairn_uri::NodeAddress::Thread { home } => format!(
            "Thread '{}' has no session yet. Read {} for the thread overview.",
            home.path(),
            cairn_uri::build_thread_uri(project_key, &home)
        ),
        cairn_uri::NodeAddress::Node { .. } => {
            format!("Node '{node_name}' not found for issue {project_key}/{number}")
        }
    }
}

pub async fn resolve_node_or_task_job_id_for_read(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
) -> Result<String, String> {
    cairn_core_base::jobs::queries::job_id_for_node_coordinate(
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
                    home.path()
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
        let project_key = project_key.to_string();
        return db
            .write(move |conn| {
                let project_key = project_key.clone();
                let home = home.clone();
                Box::pin(async move {
                    let thread_id =
                        crate::threads::thread_id_for_coordinate_conn(conn, &project_key, &home)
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
