use crate::common::load_task_job;

use cairn_core_base::storage::{LocalDb, RowExt};

const CALL_WAIT_PENDING: &str = "__CAIRN_CALL_PENDING__";
pub(crate) const CALL_WAIT_FAILED: &str = "__CAIRN_CALL_FAILED__";

pub(super) const CALL_WAIT_BUDGET: std::time::Duration = std::time::Duration::from_secs(290);

pub(crate) async fn wait_for_task_artifact(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: &str,
) -> Result<String, String> {
    // WHY: the loop holds no connection: a read pins a snapshot and would never observe the
    // call's completion, so each terminal check opens a fresh read.
    let job_id = match load_task_job(db, project_key, number, exec_seq, node_name, task_name).await
    {
        Ok((_parent_job, task_job)) => task_job.id,
        Err(error) => return Err(error),
    };

    // WHY: subscribe before the first status read so a completion between them is not missed.
    let mut rx = orch.run_completions.subscribe();
    let deadline = tokio::time::Instant::now() + CALL_WAIT_BUDGET;

    loop {
        if let Some(body) = terminal_call_body(db, &job_id).await {
            return Ok(body);
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Ok(CALL_WAIT_PENDING.to_string());
        }
        match tokio::time::timeout(remaining, rx.recv()).await {
            Ok(Ok(_run_id)) => continue,
            Ok(Err(tokio::sync::broadcast::error::RecvError::Lagged(_))) => continue,
            Ok(Err(tokio::sync::broadcast::error::RecvError::Closed)) | Err(_) => {
                return Ok(CALL_WAIT_PENDING.to_string())
            }
        }
    }
}

pub(super) async fn terminal_call_body(db: &LocalDb, job_id: &str) -> Option<String> {
    let status = latest_run_status(db, job_id).await?;
    if !matches!(
        status.as_str(),
        "complete" | "completed" | "exited" | "failed" | "crashed"
    ) {
        return None;
    }
    match cairn_core::artifacts::queries::contracted_return_artifact_data(db, job_id).await {
        Some(data) => Some(data),
        None => Some(CALL_WAIT_FAILED.to_string()),
    }
}

async fn latest_run_status(db: &LocalDb, job_id: &str) -> Option<String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    // WHY: `created_at` has second resolution; `rowid` makes a same-second restart's
                    // replacement win.
                    "SELECT status FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
                    (job_id.as_str(),),
                )
                .await?;
            Ok(rows.next().await?.and_then(|row| row.text(0).ok()))
        })
    })
    .await
    .ok()
    .flatten()
}
