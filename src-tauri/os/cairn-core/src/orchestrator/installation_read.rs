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

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::protocol::{RelayedJobProcess, RelayedProcess};
    use cairn_core_base::storage::SearchIndex;
    use cairn_fleet::project_services::{runs::ServiceRun, ServiceOwner};
    use std::sync::Arc;

    #[tokio::test]
    async fn owners_get_only_their_recorded_project_scope() {
        let index = tempfile::tempdir().unwrap();
        let dbs = DbState::new(
            Arc::new(cairn_core_base::storage::migrated_test_db("installation-read").await),
            Arc::new(SearchIndex::open_or_create(index.path()).unwrap()),
        );
        dbs.local
            .execute_script(
                "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('team','Team',1,1);
                 INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
                 VALUES('private','default','Private','private','/tmp/private',1,1),
                       ('team','team','Team','team','/tmp/team',1,1);
                 INSERT INTO threads(id,project_id,name,status,created_at,updated_at)
                 VALUES('private','private','private','active',1,1),
                       ('team','team','team','active',1,1);
                 INSERT INTO jobs(id,project_id,thread_id,status,created_at,updated_at)
                 VALUES('private','private','private','running',1,1),
                       ('team','team','team','running',1,1);
                 INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
                 VALUES('private','private','private','live',1,1),
                       ('team','team','team','live',1,1);",
            )
            .await
            .unwrap();

        let services = ServiceRuns::default();
        for (project_id, expected) in [
            ("private", InstallationReadAccess::PersonalWorkspace),
            (
                "team",
                InstallationReadAccess::Project {
                    project_id: "team".into(),
                },
            ),
        ] {
            let service_id = format!("{project_id}-service");
            services.insert(
                &service_id,
                ServiceRun {
                    project_id: project_id.into(),
                    project_key: project_id.into(),
                    owner: ServiceOwner::Thread {
                        id: project_id.into(),
                        home: cairn_uri::ThreadHome::top(project_id),
                    },
                    service: "reader".into(),
                    generation: 2,
                    default_branch: "main".into(),
                    lease_service_id: None,
                    role: ServiceRunRole::Standing,
                },
            );
            let relay = RelayedProcess {
                relay_id: cairn_common::wire_vocabulary::ResidentRelayId("relay".into()),
                process_key: "process".into(),
            };
            for (origin, run_id) in [
                (DispatchOrigin::InProcessModel, Some(project_id)),
                (DispatchOrigin::VerifiedRunLineage, Some(project_id)),
                (
                    DispatchOrigin::PageOwnerRead {
                        project_id: project_id.into(),
                    },
                    None,
                ),
                (
                    DispatchOrigin::RelayedJobProcess(RelayedJobProcess {
                        job_id: project_id.into(),
                        process: relay,
                    }),
                    Some("private"),
                ),
                (
                    DispatchOrigin::StandingService {
                        run_id: service_id.clone(),
                        generation: 2,
                    },
                    Some(service_id.as_str()),
                ),
            ] {
                let request = CallbackRequest {
                    origin: Some(origin),
                    run_id: run_id.map(str::to_string),
                    thread_id: Some("private".into()),
                    ..Default::default()
                };
                assert_eq!(
                    resolve_installation_read_access(&dbs, &services, &request)
                        .await
                        .unwrap(),
                    expected,
                );
            }

            for (run_id, generation, live) in [
                ("private", 2, true),
                (service_id.as_str(), 1, true),
                (service_id.as_str(), 2, false),
            ] {
                if !live {
                    services.remove(&service_id);
                }
                let stale = CallbackRequest {
                    run_id: Some(run_id.into()),
                    origin: Some(DispatchOrigin::StandingService {
                        run_id: service_id.clone(),
                        generation,
                    }),
                    ..Default::default()
                };
                assert!(resolve_installation_read_access(&dbs, &services, &stale)
                    .await
                    .is_err());
            }
        }

        for (origin, run_id) in [
            (None, Some("private")),
            (Some(DispatchOrigin::UnverifiedLocal), Some("private")),
            (Some(DispatchOrigin::VerifiedRunLineage), Some("missing")),
            (Some(DispatchOrigin::VerifiedRunLineage), None),
            (
                Some(DispatchOrigin::PageOwnerRead {
                    project_id: "missing".into(),
                }),
                Some("private"),
            ),
        ] {
            let request = CallbackRequest {
                origin,
                run_id: run_id.map(str::to_string),
                ..Default::default()
            };
            assert!(resolve_installation_read_access(&dbs, &services, &request)
                .await
                .is_err());
        }

        let desktop = CallbackRequest {
            origin: Some(DispatchOrigin::DesktopOperator),
            ..Default::default()
        };
        assert_eq!(
            resolve_installation_read_access(&dbs, &services, &desktop)
                .await
                .unwrap(),
            InstallationReadAccess::DesktopOperator,
        );
    }
}
