use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::paging::ReadLimits;
use cairn_core_base::storage::LocalDb;
use cairn_platform::stack::off_frame;
use cairn_uri::CairnResource;

use crate::common::reject_query_params;
use crate::diff::read_node_diff;
use crate::files::{read_issue_changed, read_issue_changed_projection};
use crate::node::{read_node_permissions, read_question, read_questions, read_task_permissions};

pub(super) async fn render(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    db: &LocalDb,
    params: Vec<QueryParam>,
) -> Result<String, String> {
    let body = match resource.clone() {
        CairnResource::NodeQuestions {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                read_questions(db, &project, number, exec_seq, &node_id, None, &params).await
            })
            .await?
        }
        CairnResource::ThreadQuestions { project, home } => {
            off_frame(|| async move {
                read_questions(
                    db,
                    &project,
                    0,
                    0,
                    &home.session_coordinate(),
                    None,
                    &params,
                )
                .await
            })
            .await?
        }
        CairnResource::ThreadQuestion {
            project,
            home,
            segment,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("thread question", &params) {
                    Err(error)
                } else {
                    read_question(
                        db,
                        &project,
                        0,
                        0,
                        &home.session_coordinate(),
                        None,
                        &segment,
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::TaskQuestions {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => {
            off_frame(|| async move {
                read_questions(
                    db,
                    &project,
                    number,
                    exec_seq,
                    &node_id,
                    Some(&task_name),
                    &params,
                )
                .await
            })
            .await?
        }
        CairnResource::NodeQuestion {
            project,
            number,
            exec_seq,
            node_id,
            segment,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("node question", &params) {
                    Err(error)
                } else {
                    read_question(db, &project, number, exec_seq, &node_id, None, &segment).await
                }
            })
            .await?
        }
        CairnResource::TaskQuestion {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            segment,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("task question", &params) {
                    Err(error)
                } else {
                    read_question(
                        db,
                        &project,
                        number,
                        exec_seq,
                        &node_id,
                        Some(&task_name),
                        &segment,
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::NodePermissions {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("node permissions", &params) {
                    Err(error)
                } else {
                    read_node_permissions(
                        db,
                        &orch.sandbox_deny_read(),
                        &project,
                        number,
                        exec_seq,
                        &node_id,
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::TaskPermissions {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("task permissions", &params) {
                    Err(error)
                } else {
                    read_task_permissions(
                        db,
                        &orch.sandbox_deny_read(),
                        &project,
                        number,
                        exec_seq,
                        &node_id,
                        &task_name,
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::Changed { project, number } => {
            off_frame(|| async move {
                if params.is_empty() {
                    read_issue_changed(orch, db, &project, number).await
                } else {
                    read_issue_changed_projection(orch, db, &project, number, &params).await
                }
            })
            .await?
        }
        CairnResource::NodeDiff {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                read_node_diff(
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
        CairnResource::ProjectImpact { project } => {
            off_frame(|| async move {
                crate::impact::read_project_impact(orch, request, db, &project, &params).await
            })
            .await?
        }
        CairnResource::NodeImpact {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                let node = crate::common::NodeCoordinate {
                    project: &project,
                    number,
                    exec_seq,
                    node_id: &node_id,
                };
                crate::impact::read_node_impact(orch, db, node, &params).await
            })
            .await?
        }
        CairnResource::NodeRelevant {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => {
            off_frame(|| async move {
                let home = crate::common::NodeCoordinate {
                    project: &project,
                    number,
                    exec_seq,
                    node_id: &node_id,
                };
                crate::relevant::read_relevant(
                    orch,
                    request,
                    db,
                    home,
                    task_name.as_deref(),
                    &params,
                )
                .await
            })
            .await?
        }
        CairnResource::NodePreview { .. } | CairnResource::IssuePreview { .. } => {
            let resource = resource.clone();
            off_frame(
                || async move { crate::previews::read_preview(orch, &resource, &params).await },
            )
            .await?
        }
        CairnResource::ProjectPreviews { project } => {
            off_frame(|| async move {
                crate::previews::read_project_previews(orch, &project, &params).await
            })
            .await?
        }
        CairnResource::ProjectPullRequests { project } => {
            off_frame(|| async move {
                crate::pull_requests::list_page(
                    db,
                    &project,
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
                .map(|page| page.body)
            })
            .await?
        }
        other => unreachable!("{other:?} is not routed to the node_review bodies"),
    };
    Ok(body)
}
