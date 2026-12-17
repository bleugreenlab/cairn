use crate::runtime::{WorkflowOwner, WorkflowRuntime};

use super::types::WorkflowEffect;

pub fn approve_job_pure(
    runtime: &WorkflowRuntime,
    job_id: &str,
) -> Result<Vec<WorkflowEffect>, String> {
    let db = runtime.database(WorkflowOwner::Job(job_id))?;
    let job_id_owned = job_id.to_string();
    crate::advancement::run_advancement_db(async move {
        db.write(|conn| {
            let job_id = job_id_owned.clone();
            Box::pin(async move {
                crate::checkpoints::confirm_latest_artifact_conn(conn, &job_id, None).await
            })
        })
        .await
        .map_err(|e| e.to_string())
    })?;
    crate::advancement::recompute_job(runtime, job_id)?;
    Ok(Vec::new())
}
