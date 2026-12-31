use super::standing::{load_stuck_resolutions, stuck_status};
use super::{dormant_thread_collection, read_node_rows, read_task_rows};

use crate::common::has_artifact_for_job;

use cairn_core_base::storage::{LocalDb, RowExt, TrackedConnection};
use cairn_uri::{build_task_artifact_uri, build_task_chat_uri};
use futures_util::future::BoxFuture;
use std::collections::HashSet;

pub(crate) async fn read_node_agent_calls(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    live_resolvers: &HashSet<String>,
) -> Result<String, String> {
    let read = read_node_rows(db, project_key, number, exec_seq, node_name, |conn, job| {
        Box::pin(async move {
            let mut calls: Vec<CallListItem> = Vec::new();
            if let Ok(mut rows) = conn
                .query(
                    "
                    SELECT uri_segment, agent_config_id, task_description, status, id
                    FROM jobs
                    WHERE parent_job_id = ?1 AND output_contract IS NOT NULL
                    ORDER BY task_index ASC, created_at ASC
                    ",
                    (job.id.as_str(),),
                )
                .await
            {
                while let Ok(Some(row)) = rows.next().await {
                    let (Ok(segment), Ok(agent), Ok(description), Ok(status), Ok(job_id)) = (
                        row.opt_text(0),
                        row.opt_text(1),
                        row.opt_text(2),
                        row.text(3),
                        row.text(4),
                    ) else {
                        continue;
                    };
                    calls.push(CallListItem {
                        job_id,
                        segment: segment.unwrap_or_else(|| "call".to_string()),
                        agent,
                        description,
                        status,
                    });
                }
            }
            calls
        })
    });
    let calls = match read.await {
        Ok((_, calls)) => calls,
        Err(error) => return Err(error),
    };

    let mut output = format!("# Agent calls — {}\n\n", node_name);
    if calls.is_empty() {
        output.push_str("No agent calls yet.\n\n");
    } else {
        output.push_str(&format!("{} call(s)\n\n", calls.len()));
        let call_ids: Vec<String> = calls.iter().map(|call| call.job_id.clone()).collect();
        let stuck = load_stuck_resolutions(db, &call_ids, live_resolvers).await;
        for CallListItem {
            job_id,
            segment,
            agent,
            description,
            status,
        } in &calls
        {
            let icon = match status.as_str() {
                "complete" => "✓",
                "running" => "◐",
                "failed" => "✗",
                "pending" => "○",
                _ => "?",
            };
            let label = description
                .clone()
                .filter(|value| !value.is_empty())
                .or_else(|| agent.clone())
                .unwrap_or_else(|| segment.clone());
            let stuck_suffix = stuck
                .iter()
                .find(|stuck| &stuck.job_id == job_id)
                .map(|stuck| format!(" — {}", stuck_status(stuck)))
                .unwrap_or_default();
            output.push_str(&format!("- {icon} {label} ({segment}){stuck_suffix}\n"));
        }
        output.push('\n');
    }
    Ok(output)
}

struct CallListItem {
    job_id: String,
    segment: String,
    agent: Option<String>,
    description: Option<String>,
    status: String,
}

struct TaskListItem {
    job_id: String,
    segment: String,
    agent: Option<String>,
    description: Option<String>,
    status: String,
    has_artifact: bool,
}

pub(crate) async fn read_node_tasks(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    live_resolvers: &HashSet<String>,
) -> Result<String, String> {
    if let Some(body) =
        dormant_thread_collection(db, project_key, number, exec_seq, node_name, task_name).await?
    {
        return Ok(body);
    }

    let read = match task_name {
        None => read_node_rows(db, project_key, number, exec_seq, node_name, |conn, job| {
            list_delegated_tasks(conn, &job.id)
        })
        .await
        .map(|(_, tasks)| tasks),
        Some(task_name) => read_task_rows(
            db,
            project_key,
            number,
            exec_seq,
            node_name,
            task_name,
            |conn, _, task| list_delegated_tasks(conn, &task.id),
        )
        .await
        .map(|(_, _, tasks)| tasks),
    };
    let tasks = match read {
        Ok(tasks) => tasks,
        Err(error) => return Err(error),
    };
    let child_path = |segment: &str| match task_name {
        Some(owner) => cairn_uri::join_task_path(owner, segment),
        None => segment.to_string(),
    };

    let mut output = match task_name {
        Some(owner) => format!("# Tasks — {node_name} / {owner}\n\n"),
        None => format!("# Tasks — {}\n\n", node_name),
    };
    if tasks.is_empty() {
        output.push_str("No delegated tasks yet.\n\n");
    } else {
        output.push_str(&format!("{} task(s)\n\n", tasks.len()));
        let task_ids: Vec<String> = tasks.iter().map(|task| task.job_id.clone()).collect();
        let stuck = load_stuck_resolutions(db, &task_ids, live_resolvers).await;
        for task in &tasks {
            let TaskListItem {
                job_id,
                segment,
                agent,
                description,
                status,
                has_artifact,
            } = task;
            let icon = match status.as_str() {
                "complete" => "✓",
                "running" => "◐",
                "failed" => "✗",
                "pending" => "○",
                _ => "?",
            };
            let label = description
                .clone()
                .filter(|value| !value.is_empty())
                .or_else(|| agent.clone())
                .unwrap_or_default();
            let path = child_path(segment);
            let chat_uri = build_task_chat_uri(project_key, number, exec_seq, node_name, &path);
            let mut detail = format!(
                "- [{}]({}) [{}]{} — chat: {}",
                segment,
                chat_uri,
                icon,
                if label.is_empty() {
                    String::new()
                } else {
                    format!(" {}", label)
                },
                chat_uri,
            );
            if *has_artifact {
                detail.push_str(&format!(
                    " · artifact: {}",
                    build_task_artifact_uri(project_key, number, exec_seq, node_name, &path),
                ));
            } else if status == "failed" || status == "cancelled" {
                detail.push_str(&format!(" — {status}, no verdict"));
            }
            if let Some(stuck) = stuck.iter().find(|stuck| &stuck.job_id == job_id) {
                detail.push_str(&format!(" — {}", stuck_status(stuck)));
            }
            detail.push('\n');
            output.push_str(&detail);
        }
        output.push('\n');
    }
    Ok(output)
}

fn list_delegated_tasks<'a>(
    conn: &'a TrackedConnection,
    owner_job_id: &'a str,
) -> BoxFuture<'a, Vec<TaskListItem>> {
    Box::pin(async move {
        let mut listed: Vec<(String, TaskListItem)> = Vec::new();
        if let Ok(mut rows) = conn
            .query(
                "
                    SELECT id, uri_segment, agent_config_id, task_description, status
                    FROM jobs
                    WHERE parent_job_id = ?1
                    ORDER BY task_index ASC, created_at ASC
                    ",
                (owner_job_id,),
            )
            .await
        {
            while let Ok(Some(row)) = rows.next().await {
                let (Ok(task_id), Ok(segment), Ok(agent), Ok(description), Ok(status)) = (
                    row.text(0),
                    row.opt_text(1),
                    row.opt_text(2),
                    row.opt_text(3),
                    row.text(4),
                ) else {
                    continue;
                };
                let segment = segment.unwrap_or_else(|| "task".to_string());
                listed.push((
                    task_id.clone(),
                    TaskListItem {
                        job_id: task_id,
                        segment,
                        agent,
                        description,
                        status,
                        has_artifact: false,
                    },
                ));
            }
        }
        let mut tasks = Vec::with_capacity(listed.len());
        for (task_id, mut task) in listed {
            task.has_artifact = has_artifact_for_job(conn, &task_id).await;
            tasks.push(task);
        }
        tasks
    })
}
