use super::dormant_thread_collection;

use cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id_for_read;
use cairn_core_base::storage::LocalDb;
use cairn_uri::build_job_todos_uri;

fn format_job_todos(
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    todos: &[cairn_core::models::TodoItem],
) -> String {
    let label = match task_name {
        Some(task_name) => format!("{}/task/{}", node_name, task_name),
        None => node_name.to_string(),
    };
    let todos_uri = build_job_todos_uri(project_key, number, exec_seq, node_name, task_name);

    if todos.is_empty() {
        return format!("# Todos — {}\n\nNo todos yet.\n\n`{}`\n", label, todos_uri);
    }

    let completed = todos.iter().filter(|t| t.status == "completed").count();
    let mut output = format!(
        "# Todos — {} ({}/{} completed)\n\n",
        label,
        completed,
        todos.len()
    );
    for todo in todos {
        let icon = match todo.status.as_str() {
            "completed" => "[✓]",
            "in_progress" => "[→]",
            _ => "[ ]",
        };
        let active = if todo.status == "in_progress" {
            todo.active_form
                .as_ref()
                .map(|f| format!(" ({})", f))
                .unwrap_or_default()
        } else {
            String::new()
        };
        let priority = todo
            .priority
            .as_ref()
            .map(|p| format!(" [{}]", p))
            .unwrap_or_default();
        output.push_str(&format!(
            "- [{}] {} {}{}{}\n",
            todo.id, icon, todo.content, active, priority
        ));
    }
    output.push_str(&format!("\n`{}`\n", todos_uri));
    output
}

pub(crate) async fn read_job_todos(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
) -> Result<String, String> {
    if let Some(body) =
        dormant_thread_collection(db, project_key, number, exec_seq, node_name, task_name).await?
    {
        return Ok(body);
    }

    let job_id = match resolve_node_or_task_job_id_for_read(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
    )
    .await
    {
        Ok(job_id) => job_id,
        Err(error) => return Err(error),
    };

    let todos = match cairn_core::todos::get_todos_for_job(db, &job_id).await {
        Ok(todos) => todos,
        Err(error) => return Err(error),
    };

    Ok(format_job_todos(
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
        &todos,
    ))
}
