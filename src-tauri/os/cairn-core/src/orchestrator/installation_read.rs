use cairn_common::protocol::{CallbackRequest, DispatchOrigin};
use cairn_core_base::db::DbState;
use cairn_core_base::run_context::{
    lookup_run_routed, project_installation_read_access, InstallationReadAccess,
};
use cairn_fleet::project_services::runs::{ServiceRunRole, ServiceRuns};

use super::Orchestrator;

impl Orchestrator {
    pub async fn installation_read_access(
        &self,
        request: &CallbackRequest,
    ) -> Result<InstallationReadAccess, String> {
        resolve_installation_read_access(&self.db, &self.project_services.runs, request).await
    }
}

async fn resolve_installation_read_access(
    dbs: &DbState,
    services: &ServiceRuns,
    request: &CallbackRequest,
) -> Result<InstallationReadAccess, String> {
    if request.reads_as_desktop() {
        return Ok(InstallationReadAccess::DesktopOperator);
    }
    let project_id = match &request.origin {
        Some(DispatchOrigin::DesktopOperator) => {
            return Ok(InstallationReadAccess::DesktopOperator)
        }
        Some(DispatchOrigin::BrowserOperator) => {
            return Ok(InstallationReadAccess::BrowserOperator)
        }
        Some(DispatchOrigin::EnrolledRemoteClient { .. }) => {
            return Ok(InstallationReadAccess::EnrolledRemoteClient);
        }
        Some(
            DispatchOrigin::InProcessModel
            | DispatchOrigin::VerifiedRunLineage
            | DispatchOrigin::RunCredential,
        ) => {
            let (run, _) = lookup_run_routed(dbs, request).await?;
            run.project_id
        }
        Some(DispatchOrigin::RelayedJobProcess(origin)) => {
            let db = cairn_core_base::routing::owning_db_for_job(dbs, &origin.job_id)
                .await
                .map_err(|error| error.to_string())?;
            db.query_text(
                "SELECT project_id FROM jobs WHERE id = ?1",
                (origin.job_id.clone(),),
            )
            .await
            .map_err(|error| format!("Could not load the relayed job: {error}"))?
            .ok_or("The relayed job could not be found")?
        }
        Some(DispatchOrigin::StandingService { run_id, generation }) => {
            let service = services
                .for_request(request)
                .filter(|service| {
                    request.run_id.as_ref() == Some(run_id)
                        && service.generation == *generation
                        && service.role == ServiceRunRole::Standing
                })
                .ok_or("This standing service incarnation is not authenticated and live")?;
            let thread_id = service
                .owner
                .thread_id()
                .ok_or("This standing service has no owning thread")?;
            let db = cairn_core_base::routing::owning_db_for_project(dbs, &service.project_id)
                .await
                .map_err(|error| error.to_string())?;
            db.query_text(
                "SELECT project_id FROM threads WHERE id = ?1 AND project_id = ?2",
                (thread_id.to_string(), service.project_id),
            )
            .await
            .map_err(|error| {
                format!("Could not load the standing service's owning thread: {error}")
            })?
            .ok_or("The standing service's owning thread could not be found")?
        }
        Some(DispatchOrigin::PageOwnerRead { project_id }) => project_id.clone(),
        Some(DispatchOrigin::ApiClient(_)) => {
            return Err("An enrolled API client has no installation read authority".into());
        }
        Some(DispatchOrigin::UnverifiedLocal) => {
            return Err("An unverified local process has no installation read authority".into());
        }
        Some(DispatchOrigin::RelayedRunLessProcess(_)) => {
            return Err(
                "A relayed process without a run or job has no installation read authority".into(),
            );
        }
        Some(DispatchOrigin::RowWrite { .. }) => {
            return Err("A row write does not grant installation read authority".into());
        }
        None => return Err("This request has no verified dispatch origin".into()),
    };
    project_installation_read_access(dbs, &project_id).await
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub async fn resolve_installation_read_access(
        dbs: &DbState,
        services: &ServiceRuns,
        request: &CallbackRequest,
    ) -> Result<InstallationReadAccess, String> {
        super::resolve_installation_read_access(dbs, services, request).await
    }
}
