use crate::orchestrator::Orchestrator;
use cairn_fleet::unreturned::fact_fields;
use cairn_fleet::unreturned::{describe, UpdateRecovery, EXECUTOR_UPDATE_UNRETURNED};

/// Mint the stranding's fact once its restart has an outcome (or the runner
/// has none to attempt). Unique per machine and build, so a redelivery is
/// absorbed and the owning thread is woken once per stranding.
pub async fn mint_unreturned(
    orch: &Orchestrator,
    recovery: &UpdateRecovery,
) -> Result<Option<i64>, String> {
    let update = &recovery.update;
    let now = cairn_fleet::unix_time_ms();
    crate::routes::mint(
        orch,
        crate::routes::Mint {
            fact: crate::routes::RouteFact {
                source: EXECUTOR_UPDATE_UNRETURNED.to_string(),
                identity: format!("{}:{}", recovery.executor_id, update.build_id),
                fields: fact_fields(recovery),
                origin: crate::routes::installation_machine_origin(orch).ok(),
                summary: Some(format!(
                    "{} {}",
                    recovery.name,
                    describe(update, recovery.last_seen_unix_ms, now)
                )),
                route_provenance: None,
            },
            record_ref: format!("cairn://executors/{}", recovery.name),
            record_id: Some(recovery.executor_id.clone()),
            project_id: None,
            presence: crate::routes::log::operator_presence().await,
            actor_job_id: None,
        },
    )
    .await
}
