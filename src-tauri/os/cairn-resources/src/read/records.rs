use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::paging;
use cairn_core_base::resource_support::paging::{ReadLimits, RecordPage};
use cairn_core_base::resource_support::query::find_query_value;
use cairn_uri::CairnResource;

use super::databases::{produce_db_rows_resource, require_installation_read};
use super::window::{grep_family_keys, strip_params};
use crate::project::produce_project_issues;

pub(super) async fn resolve_record_tail(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    params: &[QueryParam],
) -> Result<Option<Vec<QueryParam>>, String> {
    if !paging::paging(resource.kind()).renderer_owns_offset() {
        return Ok(None);
    }
    let Some(n) = find_query_value(params, "offset")
        .and_then(|value| value.trim().strip_prefix('-'))
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|n| *n > 0)
    else {
        return Ok(None);
    };
    let uri = resource.to_uri();
    match resource {
        CairnResource::Db | CairnResource::DevDb | CairnResource::ThreadDb { .. } => {
            return Err(format!(
                "`offset=-{n}` cannot tail {uri}: a SQL read's order is the one its `sql` names, \
                 so the last {n} rows are `ORDER BY <column> DESC LIMIT {n}` in the `sql` itself."
            ))
        }
        CairnResource::SearchWeb
        | CairnResource::ProjectSearch { .. }
        | CairnResource::WorkspaceSearch
        | CairnResource::JobSearch { .. } => {
            return Err(format!(
                "`offset=-{n}` cannot tail {uri}: a search pages its hits by rank and does not \
                 count them, so `limit={n}` reads the top {n}; with `sql=`, \
                 `ORDER BY <column> DESC LIMIT {n}` reads the last {n} rows."
            ))
        }
        _ => {}
    }

    let mut probe = strip_params(params, &grep_family_keys());
    probe.retain(|param| param.key != "char_offset");
    for (key, value) in [("offset", "0"), ("limit", "1")] {
        probe.push(QueryParam {
            key: key.to_string(),
            value: value.to_string(),
        });
    }
    let (total, noun) = match resource {
        CairnResource::ProjectIssues { project } => {
            let db = orch.db.for_project(project).await;
            let page = produce_project_issues(&db, project, &probe, ReadLimits::Whole).await?;
            (Some(page.total), "issues")
        }
        CairnResource::DbTable { table } | CairnResource::ThreadDbTable { table, .. } => {
            let rows = produce_db_rows_resource(
                orch,
                request,
                resource,
                (table, None),
                &probe,
                None,
                ReadLimits::Whole,
            )
            .await;
            match rows.total_units {
                Some(total) => (Some(total), "rows"),
                None => return Err(rows.content),
            }
        }
        _ => match produce_record_page(orch, request, resource, &probe).await {
            Some(page) => {
                let page = page?;
                (page.total, page.noun)
            }
            None => return Ok(None),
        },
    };
    let Some(total) = total else {
        let forward = if newest_first(resource) {
            format!(
                "It lists the newest first, so `limit={n}` reads the newest {n}, and `offset=K` \
                 continues toward the oldest."
            )
        } else {
            format!("Read it forward with `offset=K&limit={n}`; each page's footer names the next.")
        };
        return Err(format!(
            "`offset=-{n}` reads the last {n} {noun} of a collection that counts them, and {uri} \
             pages its {noun} without a total. {forward}"
        ));
    };
    let limit = find_query_value(params, "limit").and_then(|value| value.parse::<usize>().ok());
    let (offset, limit) = paging::tail_window(n, total, limit);
    let mut resolved = strip_params(params, &["offset", "limit"]);
    resolved.push(QueryParam {
        key: "offset".to_string(),
        value: offset.to_string(),
    });
    resolved.push(QueryParam {
        key: "limit".to_string(),
        value: limit.to_string(),
    });
    Ok(Some(resolved))
}

fn newest_first(resource: &CairnResource) -> bool {
    matches!(
        resource,
        CairnResource::Posts
            | CairnResource::ProjectPosts { .. }
            | CairnResource::ProjectEvents { .. }
            | CairnResource::WorkspaceEvents
            | CairnResource::ProjectPublish { .. }
            | CairnResource::Rebuilds
            | CairnResource::Requests
            | CairnResource::ProjectVcsLog { .. }
    )
}

pub(super) async fn produce_record_page(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    params: &[QueryParam],
) -> Option<Result<RecordPage, String>> {
    let limits = ReadLimits::for_request(request);
    Some(match resource {
        CairnResource::Posts => crate::posts::corpus_page(orch, request, params, limits).await,
        CairnResource::ProjectPosts { project } => {
            crate::posts::posts_page(
                &orch.db.local,
                cairn_core_base::storage::PostScope::Project(project),
                params,
                limits,
            )
            .await
        }
        CairnResource::ProjectTenets { project } => {
            let db = orch.db.for_project(project).await;
            crate::tenets::collection_page(&db, project, params, limits).await
        }
        CairnResource::ProjectPullRequests { project } => {
            let db = orch.db.for_project(project).await;
            crate::pull_requests::list_page(&db, project, params, limits).await
        }
        CairnResource::ProjectMessages { project } => {
            let db = orch.db.for_project(project).await;
            crate::messages::project_messages_page(orch, &db, project, params, limits).await
        }
        CairnResource::IssueMessages { project, number } => {
            let db = orch.db.for_project(project).await;
            crate::messages::issue_messages_page(orch, &db, project, *number, params, limits).await
        }
        CairnResource::NodeMessages {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            let db = orch.db.for_project(project).await;
            crate::messages::node_messages_page(
                orch, &db, project, *number, *exec_seq, node_id, None, params, limits,
            )
            .await
        }
        CairnResource::TaskMessages {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => {
            let db = orch.db.for_project(project).await;
            crate::messages::node_messages_page(
                orch,
                &db,
                project,
                *number,
                *exec_seq,
                node_id,
                Some(task_name),
                params,
                limits,
            )
            .await
        }
        CairnResource::ProjectServiceLog { project, service } => {
            crate::services::log_page(orch, project, None, service, params, limits).await
        }
        CairnResource::ThreadServiceLog {
            project,
            home,
            service,
        } => crate::services::log_page(orch, project, Some(home), service, params, limits).await,
        CairnResource::ProjectEventFeedback { project } => {
            crate::events::feedback_page(orch, project, params, limits).await
        }
        CairnResource::Requests => {
            match require_installation_read(orch, request, "cairn://requests").await {
                Ok(()) => crate::requests::list_page(orch, params, limits).await,
                Err(reason) => Err(reason),
            }
        }
        CairnResource::Rebuilds => crate::rebuilds::list_page(&orch.db.local, params, limits).await,
        CairnResource::ProjectPublish { project } => {
            crate::publications::list_page(orch, project, params, limits).await
        }
        CairnResource::ProjectVcsLog { project } => {
            crate::vcs::read_log_page(
                orch,
                request,
                project,
                params,
                ReadLimits::for_request(request),
            )
            .await
        }
        CairnResource::ProjectVcsBlame { project } => {
            crate::vcs::read_blame_page(
                orch,
                request,
                project,
                params,
                ReadLimits::for_request(request),
            )
            .await
        }
        CairnResource::ProjectEvents { project } => {
            crate::events::list_page(orch, Some(project), params, limits).await
        }
        CairnResource::WorkspaceEvents => {
            crate::events::list_page(orch, None, params, limits).await
        }
        CairnResource::NodeEras {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            crate::eras::read_node_eras_page(
                orch, project, *number, *exec_seq, node_id, params, limits,
            )
            .await
        }
        CairnResource::ProjectCheckResults { project, revision } => {
            crate::check_results::read_project_check_results_page(
                orch, request, project, revision, params, limits,
            )
            .await
        }
        CairnResource::NodeRebase {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            return crate::rebase::read_node_rebase_page(
                orch,
                project,
                *number,
                *exec_seq,
                node_id,
                params,
                ReadLimits::for_request(request),
            )
            .await
        }
        _ => return None,
    })
}
