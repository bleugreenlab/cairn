use cairn_common::query::QueryParam;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_uri::CairnResource;

use crate::common::reject_query_params;
use crate::node::{
    grep_node_chat, grep_node_chat_turn, grep_task_chat, grep_task_chat_turn, read_node_permission,
    read_task_permission,
};

pub(super) fn rendered_chat_turn_count(content: &str) -> usize {
    content
        .lines()
        .filter(|line| line.starts_with("## Turn "))
        .count()
}

pub(super) fn rendered_chat_total_turns(content: &str) -> Option<usize> {
    let header = content.lines().next()?;
    let marker = " turn";
    let before_marker = header.split(marker).next()?;
    before_marker
        .rsplit('·')
        .next()
        .map(str::trim)
        .and_then(|value| value.parse::<usize>().ok())
}

pub(super) fn reject_node_chat_turn_query(params: &[QueryParam]) -> Option<String> {
    let unsupported: Vec<_> = params
        .iter()
        .filter(|param| {
            !matches!(
                (param.key.as_str(), param.value.as_str()),
                ("messages", "full") | ("latest", "true" | "false" | "1" | "0")
            )
        })
        .cloned()
        .collect();
    reject_query_params("node chat turn", &unsupported)
}

pub(super) async fn grep_chat_transcript(
    orch: &Orchestrator,
    resource: &CairnResource,
    params: &[QueryParam],
    payload: &cairn_mcp::handlers::search::GrepPayload,
) -> Option<Result<cairn_core_base::resource_support::values::GrepWindow, String>> {
    if !matches!(
        resource,
        CairnResource::NodeChat { .. }
            | CairnResource::NodeChatTurn { .. }
            | CairnResource::TaskChat { .. }
            | CairnResource::TaskChatTurn { .. }
    ) {
        return None;
    }
    let routed_db = match resource.project_key() {
        Some(key) => orch.db.for_project(key).await,
        None => orch.db.local.clone(),
    };
    let db = &*routed_db;
    let found = match resource.clone() {
        CairnResource::NodeChat {
            project,
            number,
            exec_seq,
            node_id,
        } => grep_node_chat(db, &project, number, exec_seq, &node_id, params, payload).await,
        CairnResource::NodeChatTurn {
            project,
            number,
            exec_seq,
            node_id,
            turn_seq,
        } => match reject_node_chat_turn_query(params) {
            Some(error) => Err(error),
            None => {
                grep_node_chat_turn(db, &project, number, exec_seq, &node_id, turn_seq, payload)
                    .await
            }
        },
        CairnResource::TaskChat {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => {
            grep_task_chat(
                db, &project, number, exec_seq, &node_id, &task_name, params, payload,
            )
            .await
        }
        CairnResource::TaskChatTurn {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            turn_seq,
        } => match reject_query_params("task chat turn", params) {
            Some(error) => Err(error),
            None => {
                grep_task_chat_turn(
                    db, &project, number, exec_seq, &node_id, &task_name, turn_seq, payload,
                )
                .await
            }
        },
        _ => return None,
    };
    Some(found)
}

pub(super) async fn read_permission_card(
    orch: &Orchestrator,
    resource: &CairnResource,
    params: &[QueryParam],
) -> Result<crate::node::PermissionCard, String> {
    let (project, number, exec_seq, node, task, segment) = match resource {
        CairnResource::NodePermission {
            project,
            number,
            exec_seq,
            node_id,
            segment,
        } => (project, *number, *exec_seq, node_id, None, segment),
        CairnResource::TaskPermission {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            segment,
        } => (
            project,
            *number,
            *exec_seq,
            node_id,
            Some(task_name),
            segment,
        ),
        _ => unreachable!("only permission details are materialized here"),
    };
    if let Some(error) = reject_query_params(
        if task.is_some() {
            "task permission"
        } else {
            "node permission"
        },
        params,
    ) {
        return Err(error);
    }
    let db = orch.db.for_project(project).await;
    let deny_read = orch.sandbox_deny_read();
    match task {
        Some(task) => {
            read_task_permission(
                &db, &deny_read, project, number, exec_seq, node, task, segment,
            )
            .await
        }
        None => {
            read_node_permission(&db, &deny_read, project, number, exec_seq, node, segment).await
        }
    }
}
