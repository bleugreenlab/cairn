use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::paging::ReadLimits;
use cairn_core_base::storage::LocalDb;
use cairn_platform::stack::off_frame;
use cairn_uri::CairnResource;

use crate::common::reject_query_params;
use crate::issue::{read_issue_comment, read_issue_comments};
use crate::messages::{
    read_issue_messages, read_node_messages, read_project_message, read_project_messages,
};
use crate::progress::read_node_progress;
use crate::read::sql_read::wants_json;
use crate::rebase::read_node_rebase;

pub(super) async fn render(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    db: &LocalDb,
    params: Vec<QueryParam>,
) -> Result<String, String> {
    let body = match resource.clone() {
        CairnResource::ProjectMetrics { project } => {
            off_frame(|| async move {
                crate::metrics::read_project_metrics(orch, &project, &params).await
            })
            .await?
        }
        CairnResource::ProjectMetric { project, name } => {
            off_frame(|| async move {
                crate::metrics::read_metric(orch, &project, &name, &params).await
            })
            .await?
        }
        CairnResource::ProjectRoadmaps { project } => {
            off_frame(|| async move {
                crate::roadmaps::read_project_roadmaps(orch, &project, &params).await
            })
            .await?
        }
        CairnResource::ProjectRoadmap { project, slug } => {
            off_frame(|| async move {
                crate::roadmaps::read_roadmap(orch, &project, &slug, &params).await
            })
            .await?
        }
        CairnResource::ProjectChannels { project } => {
            off_frame(|| async move {
                match reject_query_params("project channels", &params) {
                    Some(error) => Err(error),
                    None => crate::project_channels::read_channels(orch, &project).await,
                }
            })
            .await?
        }
        CairnResource::ProjectLinearChannel { project } => {
            off_frame(|| async move {
                match reject_query_params("a project's Linear channel", &params) {
                    Some(error) => Err(error),
                    None => crate::project_channels::read_linear(orch, &project).await,
                }
            })
            .await?
        }
        CairnResource::ProjectLinearSession { project, number } => {
            off_frame(|| async move {
                match reject_query_params("a Linear session", &params) {
                    Some(error) => Err(error),
                    None => crate::project_channels::read_session(orch, &project, number).await,
                }
            })
            .await?
        }
        CairnResource::ThreadMetrics { project, home } => {
            off_frame(|| async move {
                crate::metrics::read_thread_metrics(orch, &project, &home, &params).await
            })
            .await?
        }
        CairnResource::NodeMetrics { project, .. } => crate::metrics::read_node_metrics(&project),
        CairnResource::NodeUpstreamSync {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                crate::upstream_sync::read(
                    orch,
                    request,
                    &project,
                    number,
                    exec_seq,
                    &node_id,
                    wants_json(&params),
                )
                .await
            })
            .await?
        }
        CairnResource::NodeRebase {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                read_node_rebase(
                    orch,
                    &project,
                    number,
                    exec_seq,
                    &node_id,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        CairnResource::ProjectMessages { project } => {
            off_frame(|| async move {
                read_project_messages(
                    orch,
                    db,
                    &project,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        CairnResource::ProjectMessage { project, id } => {
            off_frame(
                || async move { read_project_message(orch, db, &project, &id, &params).await },
            )
            .await?
        }
        CairnResource::IssueMessages { project, number } => {
            off_frame(|| async move {
                read_issue_messages(
                    orch,
                    db,
                    &project,
                    number,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        CairnResource::IssueComments { project, number } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("issue comments", &params) {
                    Err(error)
                } else {
                    read_issue_comments(db, &project, number).await
                }
            })
            .await?
        }
        CairnResource::IssueComment {
            project,
            number,
            comment_seq,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("issue comment", &params) {
                    Err(error)
                } else {
                    read_issue_comment(db, &project, number, comment_seq).await
                }
            })
            .await?
        }
        CairnResource::NodeMessages {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                read_node_messages(
                    orch,
                    db,
                    &project,
                    number,
                    exec_seq,
                    &node_id,
                    None,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        CairnResource::NodeProgress {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                read_node_progress(db, &project, number, exec_seq, &node_id, &params).await
            })
            .await?
        }
        CairnResource::TaskMessages {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => {
            off_frame(|| async move {
                read_node_messages(
                    orch,
                    db,
                    &project,
                    number,
                    exec_seq,
                    &node_id,
                    Some(&task_name),
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        other => unreachable!("{other:?} is not routed to the activity bodies"),
    };
    Ok(body)
}
