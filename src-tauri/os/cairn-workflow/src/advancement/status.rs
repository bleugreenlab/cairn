use super::*;

async fn execution_issue_id_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<Option<String>> {
    crate::storage::query_opt_text_conn(
        conn,
        "SELECT issue_id FROM executions WHERE id = ?1",
        (execution_id,),
    )
    .await
}

pub async fn transition_job_to_running_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job: &DbJob,
) -> DbResult<()> {
    let from: JobStatus = job
        .status
        .parse()
        .map_err(|e| db_internal(format!("Invalid job status for {}: {e}", job.id)))?;
    if !cairn_workflow_core::job::can_activate(&from) {
        return Err(db_internal(format!(
            "Invalid job transition for {}: {from} -> running",
            job.id
        )));
    }

    let now = chrono::Utc::now().timestamp() as i32;
    conn.execute(
        "UPDATE jobs SET status = 'running', started_at = ?1, updated_at = ?1 WHERE id = ?2",
        params![now, job.id.as_str()],
    )
    .await?;

    if let Some(execution_id) = job.execution_id.as_deref() {
        crate::transitions::outcome::recompute_execution_status_conn(conn, execution_id).await?;
        let effective_issue_id =
            job.issue_id
                .clone()
                .or(execution_issue_id_conn(conn, execution_id).await?);
        if let Some(issue_id) = effective_issue_id {
            crate::transitions::outcome::recompute_issue_status_conn(conn, &issue_id).await?;
        }
    } else if let Some(issue_id) = job.issue_id.as_deref() {
        crate::transitions::outcome::recompute_issue_status_conn(conn, issue_id).await?;
    } else {
        crate::transitions::outcome::recompute_job_owner_attention_conn(conn, &job.id, None)
            .await?;
    }

    Ok(())
}
