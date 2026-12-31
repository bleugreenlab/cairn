use super::{format_resolution_receipt, read_node_rows, read_task_rows, resume_refusal_line};

use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_uri::{build_node_permission_uri, build_task_permission_uri};

struct NodePermissionRow {
    tool_input: String,
    segment: String,
    summary: String,
    status: String,
    response: Option<String>,
    resolution: Option<cairn_db::models::ResolutionReceipt>,
    resume_error: Option<String>,
}

async fn load_node_permissions(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Vec<NodePermissionRow> {
    load_permission_rows(conn, "COALESCE(pr.job_id, r.job_id) = ?1", job_id).await
}

async fn load_node_permission(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    segment: &str,
) -> Option<NodePermissionRow> {
    let id = cairn_db::storage::address_lookup::PERMISSION_BY_SEGMENT
        .fetch_one(conn, (job_id, segment))
        .await
        .ok()
        .flatten()?
        .text(0)
        .ok()?;
    load_permission_rows(conn, "pr.id = ?1", &id)
        .await
        .into_iter()
        .next()
}

async fn load_permission_rows(
    conn: &cairn_db::storage::TrackedConnection,
    filter: &str,
    value: &str,
) -> Vec<NodePermissionRow> {
    let mut requests = Vec::new();
    let sql = format!(
        "
            SELECT pr.uri_segment, pr.tool_name, pr.tool_input, pr.status, pr.response,
                   pr.resolution_id, pr.resolution_surface, pr.resolution_provider,
                   pr.resolution_conversation, pr.resolution_actor,
                   pr.responded_at, pr.created_at, pr.resume_error
            FROM permission_requests pr
            JOIN runs r ON pr.run_id = r.id
            WHERE {filter}
            ORDER BY pr.created_at ASC, pr.id ASC
            "
    );
    if let Ok(mut rows) = conn.query(&sql, (value,)).await {
        let mut fallback_ordinal = 0;
        while let Ok(Some(row)) = rows.next().await {
            let (Ok(segment), Ok(tool_name), Ok(tool_input), Ok(status), Ok(response)) = (
                row.opt_text(0),
                row.text(1),
                row.text(2),
                row.text(3),
                row.opt_text(4),
            ) else {
                continue;
            };
            fallback_ordinal += 1;
            let summary = serde_json::from_str::<serde_json::Value>(&tool_input)
                .ok()
                .and_then(|v| {
                    v.get("summary")
                        .and_then(|s| s.as_str())
                        .map(ToString::to_string)
                })
                .unwrap_or(tool_name);
            requests.push(NodePermissionRow {
                tool_input,
                segment: segment.unwrap_or_else(|| format!("perm-{}", fallback_ordinal)),
                summary,
                status,
                response,
                resolution: row.opt_text(6).ok().flatten().map(|surface| {
                    cairn_db::models::ResolutionReceipt {
                        id: row.opt_text(5).ok().flatten(),
                        surface,
                        provider: row.opt_text(7).ok().flatten(),
                        conversation: row.opt_text(8).ok().flatten(),
                        actor: row.opt_text(9).ok().flatten(),
                        resolved_at: row
                            .opt_i64(10)
                            .ok()
                            .flatten()
                            .unwrap_or_else(|| row.i64(11).unwrap_or_default()),
                    }
                }),
                resume_error: row.opt_text(12).ok().flatten(),
            });
        }
    }
    requests
}

fn pending_permission_notice(
    request: &NodePermissionRow,
    deny_read: &[std::path::PathBuf],
) -> Option<&'static str> {
    if request.status != "pending" {
        return None;
    }
    cairn_core::internal::authorization::permission::operator_only_approval_notice(
        &request.tool_input,
        deny_read,
    )
}

pub(crate) struct PermissionCard {
    pub body: String,
    pub operator_only: bool,
}

fn render_permission_card(
    title: &str,
    request: &NodePermissionRow,
    deny_read: &[std::path::PathBuf],
) -> PermissionCard {
    let notice = pending_permission_notice(request, deny_read);
    let mut body = format!("# {title}\n\nStatus: {}\n\n", request.status);
    if let Some(notice) = notice {
        body.push_str(notice);
        body.push_str("\n\n");
    }
    body.push_str(&format!("## Request\n\n{}\n\n", request.summary));
    push_permission_resolution(&mut body, &request.status, request.response.as_deref());
    if let Some(line) = resume_refusal_line(request.resume_error.as_deref()) {
        body.push_str(&format!("## Resume\n\n{line}\n\n"));
    }
    PermissionCard {
        body,
        operator_only: notice.is_some(),
    }
}

pub(crate) async fn read_node_permissions(
    db: &LocalDb,
    deny_read: &[std::path::PathBuf],
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
) -> Result<String, String> {
    let read = read_node_rows(db, project_key, number, exec_seq, node_name, |conn, job| {
        Box::pin(async move { load_node_permissions(conn, &job.id).await })
    });
    let requests = match read.await {
        Ok((_, requests)) => requests,
        Err(error) => return Err(error),
    };

    let mut output = format!("# Permissions — {}\n\n", node_name);
    if requests.is_empty() {
        output.push_str("No permission requests yet.\n\n");
    } else {
        output.push_str(&format!("{} permission request(s)\n\n", requests.len()));
        for request in &requests {
            let icon = if request.status == "pending" {
                "\u{23f3}"
            } else {
                "\u{2713}"
            };
            output.push_str(&format!(
                "- [{}]({}) [{}] {}\n",
                request.segment,
                build_node_permission_uri(
                    project_key,
                    number,
                    exec_seq,
                    node_name,
                    &request.segment
                ),
                icon,
                request.summary,
            ));
            if let Some(notice) = pending_permission_notice(request, deny_read) {
                output.push_str(&format!("  {notice}\n"));
            } else if request.status != "pending" {
                output.push_str(&format!(
                    "  → {}\n",
                    permission_status_text(&request.status, request.response.as_deref())
                ));
            }
            if let Some(receipt) = &request.resolution {
                output.push_str(&format!("  {}\n", format_resolution_receipt(receipt)));
            }
            if let Some(line) = resume_refusal_line(request.resume_error.as_deref()) {
                output.push_str(&format!("  \u{26a0} {line}\n"));
            }
        }
        output.push('\n');
    }
    Ok(output)
}

pub(crate) async fn read_node_permission(
    db: &LocalDb,
    deny_read: &[std::path::PathBuf],
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    segment: &str,
) -> Result<PermissionCard, String> {
    let wanted = segment.to_string();
    let read = read_node_rows(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        move |conn, job| {
            let wanted = wanted.clone();
            Box::pin(async move { load_node_permission(conn, &job.id, &wanted).await })
        },
    );
    let request = match read.await {
        Ok((_, request)) => request,
        Err(error) => return Err(error),
    };
    let Some(request) = request else {
        return Err(format!(
            "Permission '{}' not found for node '{}' in issue {}/{}",
            segment, node_name, project_key, number
        ));
    };

    Ok(render_permission_card(
        &format!("Permission {segment} — {node_name}"),
        &request,
        deny_read,
    ))
}

fn permission_status_text(status: &str, response: Option<&str>) -> String {
    if status == "withdrawn" {
        let cause = cairn_core::internal::authorization::permission::withdrawn_cause(response)
            .map(|cause| cause.sentence())
            .unwrap_or("its recorded cause could not be read");
        format!("withdrawn unanswered: {cause}")
    } else {
        status.to_string()
    }
}

fn push_permission_resolution(output: &mut String, status: &str, response: Option<&str>) {
    if status == "withdrawn" {
        output.push_str(&format!(
            "## Resolution\n\n{}. It accepts no answer.\n\n",
            permission_status_text(status, response)
        ));
        return;
    }
    match response.filter(|r| !r.is_empty()) {
        Some(response) => output.push_str(&format!("## Resolution\n\n{}\n\n", response)),
        None => output.push_str("## Resolution\n\n(awaiting answer)\n\n"),
    }
}

pub(crate) async fn read_task_permissions(
    db: &LocalDb,
    deny_read: &[std::path::PathBuf],
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: &str,
) -> Result<String, String> {
    let read = read_task_rows(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
        |conn, _parent_job, task_job| {
            Box::pin(async move { load_node_permissions(conn, &task_job.id).await })
        },
    );
    let requests = match read.await {
        Ok((_, _, requests)) => requests,
        Err(error) => return Err(error),
    };

    let mut output = format!("# Permissions — {}/{}\n\n", node_name, task_name);
    if requests.is_empty() {
        output.push_str("No permission requests yet.\n\n");
    } else {
        output.push_str(&format!("{} permission request(s)\n\n", requests.len()));
        for request in &requests {
            let icon = if request.status == "pending" {
                "\u{23f3}"
            } else {
                "\u{2713}"
            };
            output.push_str(&format!(
                "- [{}]({}) [{}] {}\n",
                request.segment,
                build_task_permission_uri(
                    project_key,
                    number,
                    exec_seq,
                    node_name,
                    task_name,
                    &request.segment
                ),
                icon,
                request.summary,
            ));
            if let Some(notice) = pending_permission_notice(request, deny_read) {
                output.push_str(&format!("  {notice}\n"));
            } else if request.status != "pending" {
                output.push_str(&format!(
                    "  → {}\n",
                    permission_status_text(&request.status, request.response.as_deref())
                ));
            }
            if let Some(line) = resume_refusal_line(request.resume_error.as_deref()) {
                output.push_str(&format!("  \u{26a0} {line}\n"));
            }
        }
        output.push('\n');
    }
    Ok(output)
}

#[expect(
    clippy::too_many_arguments,
    reason = "task coordinate and card policy are independent"
)]
pub(crate) async fn read_task_permission(
    db: &LocalDb,
    deny_read: &[std::path::PathBuf],
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: &str,
    segment: &str,
) -> Result<PermissionCard, String> {
    let wanted = segment.to_string();
    let read = read_task_rows(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
        move |conn, _parent_job, task_job| {
            let wanted = wanted.clone();
            Box::pin(async move { load_node_permission(conn, &task_job.id, &wanted).await })
        },
    );
    let request = match read.await {
        Ok((_, _, request)) => request,
        Err(error) => return Err(error),
    };
    let Some(request) = request else {
        return Err(format!(
            "Permission '{}' not found for task '{}' in node '{}' of issue {}/{}",
            segment, task_name, node_name, project_key, number
        ));
    };

    Ok(render_permission_card(
        &format!("Permission {segment} — {node_name}/{task_name}"),
        &request,
        deny_read,
    ))
}
