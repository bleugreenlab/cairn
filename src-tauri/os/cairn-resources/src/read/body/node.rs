use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::paging::ReadLimits;
use cairn_core_base::resource_support::query::find_query_value;
use cairn_core_base::storage::LocalDb;
use cairn_platform::stack::off_frame;
use cairn_uri::CairnResource;

use crate::common::reject_query_params;
use crate::eras::{read_node_era, read_node_eras_collection};
use crate::issue::{read_issue_execution, read_issue_executions};
use crate::node::{
    parse_artifact_format, read_node, read_node_artifact, read_node_chat, read_node_chat_event,
    read_node_chat_raw, read_node_chat_turn, read_task, read_task_artifact, read_task_chat,
    read_task_chat_event, read_task_chat_raw, read_task_chat_turn, ArtifactCoordinates,
};
use crate::read::transcript::reject_node_chat_turn_query;
use crate::symbols::{read_node_symbols, read_project_symbols};

pub(super) async fn render(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    db: &LocalDb,
    params: Vec<QueryParam>,
) -> Result<String, String> {
    let body = match resource.clone() {
        CairnResource::Issue { project, number } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("issue", &params) {
                    Err(error)
                } else {
                    let dbs = orch.db.all_dbs().await;
                    let upstream = crate::issue::upstream_pr_section(db, &project, number).await;
                    let mut overview = off_frame(|| {
                        crate::issue::read_issue_with_sections(
                            db,
                            &orch.db.local,
                            &dbs,
                            &project,
                            number,
                            upstream,
                        )
                    })
                    .await?;
                    overview.push_str(
                        &crate::issue::armed_merge_section(orch, db, &project, number).await,
                    );
                    overview.push_str(
                        &crate::vcs::branch_summaries(
                            orch,
                            db,
                            &project,
                            crate::vcs::BranchSummaryScope::Issue(number),
                        )
                        .await,
                    );
                    Ok(overview)
                }
            })
            .await?
        }
        CairnResource::IssueExecutions { project, number } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("issue executions", &params) {
                    Err(error)
                } else {
                    read_issue_executions(db, &project, number).await
                }
            })
            .await?
        }
        CairnResource::IssueExecution {
            project,
            number,
            exec_seq,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("execution snapshot", &params) {
                    Err(error)
                } else {
                    read_issue_execution(db, &project, number, exec_seq).await
                }
            })
            .await?
        }
        CairnResource::Node {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                let unexpected: Vec<&str> = params
                    .iter()
                    .filter(|param| param.key != "diff")
                    .map(|param| param.key.as_str())
                    .collect();
                if !unexpected.is_empty() {
                    Err(format!(
                        "Query parameters are not supported on node resources: {}",
                        unexpected.join(", ")
                    ))
                } else {
                    let diff_full = find_query_value(&params, "diff") == Some("full");
                    read_node(orch, &project, number, exec_seq, &node_id, diff_full).await
                }
            })
            .await?
        }
        CairnResource::Task {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("task", &params) {
                    Err(error)
                } else {
                    match cairn_core::internal::execution::jobs::liveness::WorkObserver::read(orch)
                        .await
                    {
                        Ok(observer) => {
                            read_task(
                                db,
                                &orch.launch_admission_waits,
                                &observer,
                                &project,
                                number,
                                exec_seq,
                                &node_id,
                                &task_name,
                            )
                            .await
                        }
                        Err(error) => Err(format!("Failed to read task '{task_name}': {error}")),
                    }
                }
            })
            .await?
        }
        CairnResource::NodeChat {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                read_node_chat(db, &project, number, exec_seq, &node_id, &params).await
            })
            .await?
        }
        CairnResource::NodeChatRaw {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                read_node_chat_raw(db, &project, number, exec_seq, &node_id, &params).await
            })
            .await?
        }
        CairnResource::NodeChatTurn {
            project,
            number,
            exec_seq,
            node_id,
            turn_seq,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_node_chat_turn_query(&params) {
                    Err(error)
                } else {
                    read_node_chat_turn(db, &project, number, exec_seq, &node_id, turn_seq).await
                }
            })
            .await?
        }
        CairnResource::NodeChatEvent {
            project,
            number,
            exec_seq,
            node_id,
            run_seq,
            event_seq,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("node chat event", &params) {
                    Err(error)
                } else {
                    read_node_chat_event(
                        db, &project, number, exec_seq, &node_id, run_seq, event_seq,
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::NodeArtifact {
            project,
            number,
            exec_seq,
            node_id,
            name,
        } => {
            off_frame(|| async move {
                match parse_artifact_format(&params, true) {
                    Err(error) => Err(error),
                    Ok((format, diff_full)) => {
                        read_node_artifact(
                            orch,
                            ArtifactCoordinates {
                                project_key: &project,
                                number,
                                exec_seq,
                                node_name: &node_id,
                            },
                            name.as_deref(),
                            format,
                            diff_full,
                            request.run_id.as_deref().filter(|run| !run.is_empty()),
                        )
                        .await
                    }
                }
            })
            .await?
        }
        CairnResource::TaskChat {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => {
            off_frame(|| async move {
                read_task_chat(
                    db, &project, number, exec_seq, &node_id, &task_name, &params,
                )
                .await
            })
            .await?
        }
        CairnResource::TaskChatRaw {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => {
            off_frame(|| async move {
                read_task_chat_raw(
                    db, &project, number, exec_seq, &node_id, &task_name, &params,
                )
                .await
            })
            .await?
        }
        CairnResource::TaskChatTurn {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            turn_seq,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("task chat turn", &params) {
                    Err(error)
                } else {
                    read_task_chat_turn(
                        db, &project, number, exec_seq, &node_id, &task_name, turn_seq,
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::TaskChatEvent {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            run_seq,
            event_seq,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("task chat event", &params) {
                    Err(error)
                } else {
                    read_task_chat_event(
                        db, &project, number, exec_seq, &node_id, &task_name, run_seq, event_seq,
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::TaskArtifact {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            name,
        } => {
            off_frame(|| async move {
                match parse_artifact_format(&params, false) {
                    Err(error) => Err(error),
                    Ok((format, _)) => {
                        read_task_artifact(
                            orch,
                            db,
                            ArtifactCoordinates {
                                project_key: &project,
                                number,
                                exec_seq,
                                node_name: &node_id,
                            },
                            &task_name,
                            name.as_deref(),
                            format,
                        )
                        .await
                    }
                }
            })
            .await?
        }
        CairnResource::NodeSymbols {
            project,
            number,
            exec_seq,
            node_id,
            symbol,
        } => {
            off_frame(|| async move {
                read_node_symbols(
                    orch,
                    crate::common::NodeCoordinate {
                        project: &project,
                        number,
                        exec_seq,
                        node_id: &node_id,
                    },
                    symbol.as_deref(),
                    &params,
                    request,
                )
                .await
            })
            .await?
        }
        CairnResource::ProjectSymbols { project, symbol } => {
            off_frame(|| async move {
                read_project_symbols(orch, &project, symbol.as_deref(), &params).await
            })
            .await?
        }
        CairnResource::NodeEras {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            off_frame(|| async move {
                read_node_eras_collection(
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
        CairnResource::NodeEra {
            project,
            number,
            exec_seq,
            node_id,
            era_seq,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("node era", &params) {
                    Err(error)
                } else {
                    read_node_era(orch, &project, number, exec_seq, &node_id, era_seq).await
                }
            })
            .await?
        }
        other => unreachable!("{other:?} is not routed to the node bodies"),
    };
    Ok(body)
}
