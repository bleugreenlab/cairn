use super::*;

pub fn advance_execution_impl(
    runtime: &WorkflowRuntime,
    execution_id: &str,
) -> Result<Vec<Job>, String> {
    let execution_id = execution_id.to_string();
    let db = runtime.database(WorkflowOwner::Execution(&execution_id))?;
    let newly_ready = run_advancement_db(async move {
        db.write(|conn| {
            let execution_id = execution_id.clone();
            Box::pin(async move {
                let sql = format!(
                    "SELECT {JOB_COLUMNS}
                     FROM jobs
                     WHERE execution_id = ?1 AND status = 'pending'
                     ORDER BY created_at ASC"
                );
                let mut rows = conn.query(&sql, (execution_id.as_str(),)).await?;
                let mut pending_jobs = Vec::new();
                while let Some(row) = rows.next().await? {
                    pending_jobs.push(db_job_from_row(&row)?);
                }

                let mut newly_ready = Vec::new();
                for job in pending_jobs {
                    if is_job_ready_conn(conn, &job).await? {
                        transition_job_to_running_conn(conn, &job).await?;
                        let updated_job = load_job_by_id_conn(conn, &job.id)
                            .await?
                            .ok_or_else(|| db_internal(format!("Job not found: {}", job.id)))?;
                        newly_ready.push(Job::try_from(updated_job).map_err(db_internal)?);
                    }
                }

                Ok(newly_ready)
            })
        })
        .await
        .map_err(|e| format!("Failed to advance execution: {e}"))
    })?;

    if !newly_ready.is_empty() {
        for job in &newly_ready {
            let _ = runtime
                .emitter
                .emit("db-change", cairn_db::changes::job_db_change(job, "update"));
            if let Some(execution_id) = job.execution_id.as_deref() {
                let _ = runtime.emitter.emit(
                    "db-change",
                    cairn_db::changes::execution_db_change_ids(
                        "update",
                        execution_id,
                        job.issue_id.as_deref(),
                        &job.project_id,
                    ),
                );
            }
            if let Some(issue_id) = job.issue_id.as_deref() {
                let _ = runtime.emitter.emit(
                    "db-change",
                    cairn_db::changes::issue_db_change_ids(
                        "update",
                        issue_id,
                        Some(&job.project_id),
                    ),
                );
            }
        }
    }

    Ok(newly_ready)
}
