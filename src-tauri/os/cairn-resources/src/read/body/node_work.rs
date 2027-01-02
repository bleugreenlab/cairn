use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::paging::ReadLimits;
use cairn_core_base::storage::LocalDb;
use cairn_platform::stack::off_frame;
use cairn_uri::CairnResource;

use crate::common::reject_query_params;
use crate::node::{
    read_job_todos, read_job_write, read_node_agent_calls, read_node_batches, read_node_checks,
    read_node_tasks, read_node_wakes, read_task_checks,
};

pub(super) async fn render(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    db: &LocalDb,
    params: Vec<QueryParam>,
) -> Result<String, String> {
    let body = match resource.clone() {
        CairnResource::JobTodos {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("todos", &params) {
                    Err(error)
                } else {
                    read_job_todos(
                        db,
                        &project,
                        number,
                        exec_seq,
                        &node_id,
                        task_name.as_deref(),
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::HomeFeed {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => {
            off_frame(|| async move {
                crate::feed::read_home_feed(
                    orch,
                    crate::common::NodeCoordinate {
                        project: &project,
                        number,
                        exec_seq,
                        node_id: &node_id,
                    },
                    task_name.as_deref(),
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        CairnResource::NodeTasks {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("node tasks", &params) {
                    Err(error)
                } else {
                    read_node_tasks(
                        db,
                        &project,
                        number,
                        exec_seq,
                        &node_id,
                        task_name.as_deref(),
                        &cairn_core::internal::runs::durable_suspend::live_resolvers(orch),
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::NodeAgentCalls {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("node agent calls", &params) {
                    Err(error)
                } else {
                    read_node_agent_calls(
                        db,
                        &project,
                        number,
                        exec_seq,
                        &node_id,
                        &cairn_core::internal::runs::durable_suspend::live_resolvers(orch),
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::NodeWakes {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("node wakes", &params) {
                    Err(error)
                } else {
                    read_node_wakes(db, &project, number, exec_seq, &node_id).await
                }
            })
            .await?
        }
        CairnResource::NodeChecks {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("node checks", &params) {
                    Err(error)
                } else {
                    read_node_checks(orch, &project, number, exec_seq, &node_id).await
                }
            })
            .await?
        }
        CairnResource::NodeCheckRequests {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("open check requests", &params) {
                    Err(error)
                } else {
                    crate::check_requests::read_open_check_requests(
                        orch, &project, number, exec_seq, &node_id, None,
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::TaskCheckRequests {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("open check requests", &params) {
                    Err(error)
                } else {
                    crate::check_requests::read_open_check_requests(
                        orch,
                        &project,
                        number,
                        exec_seq,
                        &node_id,
                        Some(&task_name),
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::NodeBatches {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("node batches", &params) {
                    Err(error)
                } else {
                    read_node_batches(orch, db, &project, number, exec_seq, &node_id, None, None)
                        .await
                }
            })
            .await?
        }
        CairnResource::NodeBatch {
            project,
            number,
            exec_seq,
            node_id,
            request_id,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("node batch", &params) {
                    Err(error)
                } else {
                    read_node_batches(
                        orch,
                        db,
                        &project,
                        number,
                        exec_seq,
                        &node_id,
                        None,
                        Some(&request_id),
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::TaskBatches {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("task batches", &params) {
                    Err(error)
                } else {
                    read_node_batches(
                        orch,
                        db,
                        &project,
                        number,
                        exec_seq,
                        &node_id,
                        Some(&task_name),
                        None,
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::TaskBatch {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            request_id,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("task batch", &params) {
                    Err(error)
                } else {
                    read_node_batches(
                        orch,
                        db,
                        &project,
                        number,
                        exec_seq,
                        &node_id,
                        Some(&task_name),
                        Some(&request_id),
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::NodeCalls {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                let asked = crate::calls::asked_of_collection("node calls", &params)?;
                crate::calls::read(orch, db, &project, number, exec_seq, &node_id, None, asked)
                    .await
            })
            .await?
        }
        CairnResource::NodeCall {
            project,
            number,
            exec_seq,
            node_id,
            call,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("node call", &params) {
                    Err(error)
                } else {
                    crate::calls::read(
                        orch,
                        db,
                        &project,
                        number,
                        exec_seq,
                        &node_id,
                        None,
                        crate::calls::Asked::Number(call),
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::TaskCalls {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => {
            off_frame(|| async move {
                let asked = crate::calls::asked_of_collection("task calls", &params)?;
                crate::calls::read(
                    orch,
                    db,
                    &project,
                    number,
                    exec_seq,
                    &node_id,
                    Some(&task_name),
                    asked,
                )
                .await
            })
            .await?
        }
        CairnResource::TaskCall {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            call,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("task call", &params) {
                    Err(error)
                } else {
                    crate::calls::read(
                        orch,
                        db,
                        &project,
                        number,
                        exec_seq,
                        &node_id,
                        Some(&task_name),
                        crate::calls::Asked::Number(call),
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::NodeWrite {
            project,
            number,
            exec_seq,
            node_id,
            write_id,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("node write", &params) {
                    Err(error)
                } else {
                    read_job_write(
                        orch, db, &project, number, exec_seq, &node_id, None, &write_id,
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::TaskWrite {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            write_id,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("task write", &params) {
                    Err(error)
                } else {
                    read_job_write(
                        orch,
                        db,
                        &project,
                        number,
                        exec_seq,
                        &node_id,
                        Some(&task_name),
                        &write_id,
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::TaskChecks {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("task checks", &params) {
                    Err(error)
                } else {
                    read_task_checks(orch, &project, number, exec_seq, &node_id, &task_name).await
                }
            })
            .await?
        }
        other => unreachable!("{other:?} is not routed to the node_work bodies"),
    };
    Ok(body)
}
