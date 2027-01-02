use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::paging::ReadLimits;
use cairn_platform::stack::off_frame;
use cairn_uri::CairnResource;

use crate::read::databases::{
    produce_db_rows_resource, produce_db_sql_resource, produce_dev_collection_resource,
    produce_dev_db_sql_resource, produce_dev_pid_resource, produce_thread_db_resource,
    produce_thread_db_schema_resource,
};

pub(super) async fn render(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    params: Vec<QueryParam>,
) -> Result<String, String> {
    let body = match resource.clone() {
        CairnResource::ProjectVcsDiff { project } => {
            return off_frame(|| async move {
                crate::vcs::read_vcs(
                    orch,
                    request,
                    &project,
                    crate::vcs::VcsOp::Diff,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await
        }
        CairnResource::ProjectVcsAncestry { project } => {
            return off_frame(|| async move {
                crate::vcs::read_vcs(
                    orch,
                    request,
                    &project,
                    crate::vcs::VcsOp::Ancestry,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await
        }
        CairnResource::ProjectVcsLog { project } => {
            return off_frame(|| async move {
                crate::vcs::read_vcs(
                    orch,
                    request,
                    &project,
                    crate::vcs::VcsOp::Log,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await
        }
        CairnResource::ProjectVcsBlame { project } => {
            return off_frame(|| async move {
                crate::vcs::read_vcs(
                    orch,
                    request,
                    &project,
                    crate::vcs::VcsOp::Blame,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await
        }
        CairnResource::Db => {
            off_frame(|| async move {
                produce_db_sql_resource(orch, request, &params, None)
                    .await
                    .into_body()
            })
            .await?
        }
        CairnResource::ThreadDb { project, home } => {
            off_frame(|| async move {
                produce_thread_db_resource(orch, request, &project, &home, &params, None)
                    .await
                    .into_body()
            })
            .await?
        }
        CairnResource::ThreadDbSchema { project, home } => {
            off_frame(|| async move {
                produce_thread_db_schema_resource(orch, &project, &home, None)
                    .await
                    .into_body()
            })
            .await?
        }
        CairnResource::ThreadDbTable { ref table, .. } | CairnResource::DbTable { ref table } => {
            off_frame(|| async move {
                produce_db_rows_resource(
                    orch,
                    request,
                    resource,
                    (table, None),
                    &params,
                    None,
                    ReadLimits::for_request(request),
                )
                .await
                .into_body()
            })
            .await?
        }
        CairnResource::ThreadDbRow {
            ref table, ref pk, ..
        }
        | CairnResource::DbRow { ref table, ref pk } => {
            off_frame(|| async move {
                produce_db_rows_resource(
                    orch,
                    request,
                    resource,
                    (table, Some(pk)),
                    &params,
                    None,
                    ReadLimits::for_request(request),
                )
                .await
                .into_body()
            })
            .await?
        }
        CairnResource::Dev => {
            off_frame(|| async move { produce_dev_collection_resource(None).await.into_body() })
                .await?
        }
        CairnResource::DevDb => {
            off_frame(|| async move {
                produce_dev_db_sql_resource(&params, None, ReadLimits::for_request(request))
                    .await
                    .into_body()
            })
            .await?
        }
        CairnResource::DevPid => {
            off_frame(|| async move { produce_dev_pid_resource(&params, None).await.into_body() })
                .await?
        }
        CairnResource::Logs => {
            off_frame(|| async move { crate::logs::read_logs_body(orch, request, &params).await })
                .await?
        }
        other => unreachable!("{other:?} is not routed to the store bodies"),
    };
    Ok(body)
}
