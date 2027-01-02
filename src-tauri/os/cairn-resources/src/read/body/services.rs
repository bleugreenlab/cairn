use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::paging::ReadLimits;
use cairn_core_base::storage::LocalDb;
use cairn_platform::stack::off_frame;
use cairn_uri::CairnResource;

use crate::common::reject_query_params;
use crate::workflows::{read_workflow, read_workflows_collection};

pub(super) async fn render(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    db: &LocalDb,
    params: Vec<QueryParam>,
) -> Result<String, String> {
    let body = match resource.clone() {
        CairnResource::ProjectPages { project } => {
            off_frame(|| async move {
                cairn_pages::read_project_pages(
                    orch,
                    request,
                    db,
                    &project,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        CairnResource::NodePages {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("pages", &params) {
                    Err(error)
                } else {
                    cairn_pages::read_pages(orch, request, db, &project, number, exec_seq, &node_id)
                        .await
                }
            })
            .await?
        }
        page @ CairnResource::NodePage { .. } => {
            off_frame(|| async move {
                let address = cairn_pages::PageAddress::from_resource(&page)
                    .expect("a NodePage names a page");
                cairn_pages::read_page(orch, request, db, &address, &params).await
            })
            .await?
        }
        log @ CairnResource::NodePageLog { .. } => {
            off_frame(|| async move {
                let address = cairn_pages::PageAddress::from_resource(&log)
                    .expect("a NodePageLog names a page");
                cairn_pages::read_page_log(
                    &orch.db.local,
                    db,
                    &address,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        CairnResource::Workflows => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("workflows", &params) {
                    Err(error)
                } else {
                    read_workflows_collection(orch, request, None).await
                }
            })
            .await?
        }
        CairnResource::Workflow { workflow_id } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("workflow", &params) {
                    Err(error)
                } else {
                    read_workflow(orch, request, &workflow_id, None).await
                }
            })
            .await?
        }
        CairnResource::ProjectWorkflows { project } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("project workflows", &params) {
                    Err(error)
                } else {
                    read_workflows_collection(orch, request, Some(&project)).await
                }
            })
            .await?
        }
        CairnResource::ProjectWorkflow {
            project,
            workflow_id,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("project workflow", &params) {
                    Err(error)
                } else {
                    read_workflow(orch, request, &workflow_id, Some(&project)).await
                }
            })
            .await?
        }
        CairnResource::ProjectServices { project } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("project services", &params) {
                    Err(error)
                } else {
                    crate::services::read_index(orch, &project).await
                }
            })
            .await?
        }
        CairnResource::ProjectService { project, service } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("project service", &params) {
                    Err(error)
                } else {
                    crate::services::read_service(orch, &project, &service).await
                }
            })
            .await?
        }
        CairnResource::ProjectServiceStatus { project, service } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("service status", &params) {
                    Err(error)
                } else {
                    crate::services::read_status(orch, &project, None, &service).await
                }
            })
            .await?
        }
        CairnResource::ProjectServiceLog { project, service } => {
            off_frame(|| async move {
                crate::services::read_log(
                    orch,
                    &project,
                    None,
                    &service,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        CairnResource::ProjectPublish { project } => {
            off_frame(|| async move {
                crate::publications::read_collection(
                    orch,
                    &project,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        CairnResource::ProjectPublication { project, id } => {
            off_frame(|| async move {
                crate::publications::read_publication(orch, &project, &id, &params).await
            })
            .await?
        }
        CairnResource::ProjectPublicationLegLog {
            project,
            id,
            target,
            leg,
        } => {
            off_frame(|| async move {
                crate::publications::read_leg_log(
                    orch,
                    &project,
                    &id,
                    &target,
                    &leg,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        CairnResource::ThreadBuckets { project, home } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("thread buckets", &params) {
                    Err(error)
                } else {
                    crate::buckets::read_thread_buckets(orch, request, &project, &home).await
                }
            })
            .await?
        }
        resource @ (CairnResource::ThreadTools { .. }
        | CairnResource::ThreadTool { .. }
        | CairnResource::NodeTools { .. }
        | CairnResource::NodeTool { .. }) => {
            off_frame(|| crate::tools::read(orch, request, resource)).await?
        }
        CairnResource::ThreadServices { project, home } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("thread services", &params) {
                    Err(error)
                } else {
                    crate::services::read_thread_index(orch, &project, &home).await
                }
            })
            .await?
        }
        CairnResource::ThreadService {
            project,
            home,
            service,
        } => {
            off_frame(|| async move {
                crate::services::read_thread_service(orch, &project, &home, &service, &params).await
            })
            .await?
        }
        CairnResource::ThreadServiceStatus {
            project,
            home,
            service,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("service status", &params) {
                    Err(error)
                } else {
                    crate::services::read_status(orch, &project, Some(&home), &service).await
                }
            })
            .await?
        }
        CairnResource::ThreadServiceLog {
            project,
            home,
            service,
        } => {
            off_frame(|| async move {
                crate::services::read_log(
                    orch,
                    &project,
                    Some(&home),
                    &service,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        other => unreachable!("{other:?} is not routed to the services bodies"),
    };
    Ok(body)
}
