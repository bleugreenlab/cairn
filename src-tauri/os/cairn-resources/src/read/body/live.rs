use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::paging::ReadLimits;
use cairn_core_base::storage::LocalDb;
use cairn_platform::stack::off_frame;
use cairn_uri::CairnResource;

use super::render_help;
use crate::common::reject_query_params;

pub(super) async fn render(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    db: &LocalDb,
    params: Vec<QueryParam>,
) -> Result<String, String> {
    let body = match resource.clone() {
        CairnResource::NodeTerminal { .. }
        | CairnResource::TaskTerminal { .. }
        | CairnResource::ProjectTerminal { .. } => {
            "Terminal URIs are handled by read_resource".to_string()
        }
        CairnResource::NodeRepl {
            project,
            number,
            exec_seq,
            node_id,
            slug,
        } => off_frame(|| async move {
            if let Some(error) = reject_query_params("repl", &params) {
                Err(error)
            } else {
                let job_id = cairn_mcp::repl::resolve_node_repl_job_id(
                    db, &project, number, exec_seq, &node_id,
                )
                .await;
                let session = job_id
                    .as_deref()
                    .and_then(|jid| orch.repl_state.get(jid, &slug));
                let record = match job_id.as_deref() {
                    Some(jid) => {
                        cairn_core::internal::execution::repl::store::load(db, jid, &slug)
                            .await
                            .unwrap_or_default()
                    }
                    None => None,
                };
                Ok(cairn_mcp::repl::render_status(
                    &slug,
                    record.as_ref(),
                    session.as_ref(),
                ))
            }
        }).await?,
        CairnResource::NodeBrowser { .. }
        | CairnResource::TaskBrowser { .. }
        | CairnResource::ProjectBrowser { .. } => off_frame(|| async move {
            match crate::browsers::parse_browser_read_mode(&params) {
                Ok(crate::browsers::BrowserReadMode::Content(format, mode)) => {
                    crate::browsers::render_browser(orch, resource, format, mode).await
                }
                Ok(crate::browsers::BrowserReadMode::Console { limit }) => {
                    crate::browsers::render_browser_console(orch, resource, limit).await
                }
                Ok(crate::browsers::BrowserReadMode::Network { limit }) => {
                    crate::browsers::render_browser_network(orch, resource, limit).await
                }
                Ok(crate::browsers::BrowserReadMode::Interactive { limit }) => {
                    crate::browsers::render_browser_interactive(orch, resource, limit).await
                }
                Ok(crate::browsers::BrowserReadMode::Screenshot) => {
                    Err("Browser screenshots are images; read cairn:~/browser?screenshot on its own (not combined with grep).".to_string())
                }
                Err(error) => Err(error),
            }
        }).await?,
        CairnResource::ProjectBrowserNetworkRequest { .. }
        | CairnResource::NodeBrowserNetworkRequest { .. }
        | CairnResource::TaskBrowserNetworkRequest { .. } => off_frame(|| async move {
            crate::browsers::render_browser_network_request(orch, resource).await
        }).await?,
        CairnResource::Bug => {
            return Err(
                "cairn://bug is write-only; use change with mode=append to submit reports".to_string(),
            );
        }
        CairnResource::DevLaunchTicket => {
            return Err(
                "cairn://dev/launch-ticket is write-only; `bun dev:instance` appends to it from a run"
                    .to_string(),
            );
        }
        CairnResource::Rebuilds => off_frame(|| async move {
            crate::rebuilds::read_collection(
                &orch.db.local,
                &params,
                ReadLimits::for_request(request),
            )
            .await
        }).await?,
        CairnResource::Rebuild { id } => off_frame(|| async move {crate::rebuilds::read_rebuild(&orch.db.local, &id).await}).await?,
        CairnResource::Help => render_help(&params),
        CairnResource::SearchWeb
        | CairnResource::ProjectSearch { .. }
        | CairnResource::WorkspaceSearch
        | CairnResource::JobSearch { .. } => off_frame(|| async move {
            cairn_search::resource::page(orch, request, resource, &params)
                .await
                .map(|page| page.body)
        }).await?,
        CairnResource::StoredSearch { .. }
        | CairnResource::Searches
        | CairnResource::NodeSearches { .. } => off_frame(|| async move {
            cairn_search::stored::page(orch, request, resource, &params)
                .await
                .map(|page| page.body)
        }).await?,
        CairnResource::Mcp { server, resource } => off_frame(|| async move {
            cairn_mcp::handlers::mcp_resources::handle_mcp_read(
                orch, request, server, resource,
            )
            .await
        }).await?,
        other => unreachable!("{other:?} is not routed to the live bodies"),
    };
    Ok(body)
}
