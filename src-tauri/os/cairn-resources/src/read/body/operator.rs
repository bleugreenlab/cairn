use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::paging::ReadLimits;
use cairn_core_base::resource_support::query::find_query_value;
use cairn_platform::stack::off_frame;
use cairn_uri::CairnResource;

use crate::read::databases::require_installation_read;

pub(super) async fn render(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    params: Vec<QueryParam>,
) -> Result<String, String> {
    let body = match resource.clone() {
        CairnResource::Channels => {
            off_frame(
                || async move { crate::channels::render_channels(orch, request, &params).await },
            )
            .await?
        }
        CairnResource::ChannelsProvider { provider } => {
            off_frame(|| async move {
                crate::channels::render_provider(
                    orch,
                    request,
                    &provider,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        CairnResource::ChannelsConversation { provider, path } => {
            off_frame(|| async move {
                crate::channels::render_conversation(
                    orch,
                    request,
                    &provider,
                    &path,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        CairnResource::ProjectEventFeedback { project } => {
            off_frame(|| async move {
                crate::events::render_feedback(
                    orch,
                    &project,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        CairnResource::Operator => {
            off_frame(|| async move {
                crate::operator::render_operator(
                    orch,
                    request,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        CairnResource::OperatorTransport { provider } => {
            off_frame(|| async move {
                crate::operator::render_transport(
                    orch,
                    request,
                    &provider,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        CairnResource::Requests => {
            off_frame(|| async move {
                require_installation_read(orch, request, "cairn://requests").await?;
                crate::requests::read_requests(orch, &params, ReadLimits::for_request(request))
                    .await
            })
            .await?
        }
        CairnResource::Request { id } => {
            off_frame(|| async move {
                let access = orch.installation_read_access(request).await;
                crate::requests::read_request(orch, access, &id, &params).await
            })
            .await?
        }
        CairnResource::Grants => {
            off_frame(|| async move {
                match find_query_value(&params, "view") {
                    Some("decisions") => crate::grants::read_decisions(&orch.db.local).await,
                    Some("leases") => Ok(crate::grants::read_leases()),
                    Some("incidents") => crate::grants::read_incidents(&orch.db.local).await,
                    Some("reach") => {
                        crate::grants::read_reach(orch, request.run_id.as_deref()).await
                    }
                    Some("uses") => {
                        crate::grants::read_uses(
                            orch,
                            request.run_id.as_deref(),
                            find_query_value(&params, "label"),
                        )
                        .await
                    }
                    None | Some("grants") => crate::grants::read_grants(&orch.db.local).await,
                    Some(other) => Err(format!(
                        "Unknown view '{other}' for cairn://grants; expected grants, decisions, \
                     leases, incidents, reach, or uses"
                    )),
                }
            })
            .await?
        }
        CairnResource::Grant { id } => {
            off_frame(|| async move { crate::grants::read_grant(&orch.db.local, &id).await })
                .await?
        }
        other => unreachable!("{other:?} is not routed to the operator bodies"),
    };
    Ok(body)
}
