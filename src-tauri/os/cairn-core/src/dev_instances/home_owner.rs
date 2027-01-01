pub use cairn_common::dev_instance_home::LaunchActor;
use cairn_db::turso::params;

use super::launch_ticket::Issuer;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;

pub async fn launch_actor(
    orch: &Orchestrator,
    issuer: Option<&Issuer>,
) -> Result<LaunchActor, String> {
    let run_id = match issuer {
        None => return Ok(LaunchActor::Operator),
        Some(Issuer::Run(run_id)) => run_id.clone(),
        Some(Issuer::Terminal(terminal)) => match &terminal.created_by_run_id {
            Some(run_id) => run_id.clone(),
            None => return Ok(LaunchActor::Operator),
        },
    };
    let owned = run_id.clone();
    let job_id = orch
        .db
        .local
        .read(move |conn| {
            let run_id = owned.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT job_id FROM runs WHERE id = ?1 LIMIT 1",
                        params![run_id.as_str()],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                row.opt_text(0)
            })
        })
        .await
        .map_err(|error| {
            format!("Refused: could not read which job run {run_id} belongs to ({error}), so this launch cannot be attributed. Nothing was changed.")
        })?
        .map(|job_id| job_id.trim().to_string())
        .filter(|job_id| !job_id.is_empty())
        .ok_or_else(|| {
            format!("Refused: run {run_id} belongs to no job, so this launch cannot be attributed, and an unattributed launch from inside a run is not the operator's. Nothing was changed.")
        })?;
    let node = crate::messages::delivery::node_uri_for_job(&orch.db.local, &job_id).await;
    Ok(LaunchActor::Job { job_id, node })
}
