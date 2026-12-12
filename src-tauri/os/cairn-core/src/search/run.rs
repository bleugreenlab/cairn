use super::reads::{self, Mode, SearchRecord, SearchTiming, StoredResult};
use cairn_common::query::QueryParam;
use std::{cell::Cell, future::Future, time::Instant};

tokio::task_local! {
    static REDIRECT: Cell<Option<cairn_uri::legacy::Legacy>>;
}

/// Carry translation provenance to the search engine without admitting a query
/// key that callers could use to forge it.
pub(crate) async fn with_redirect<T>(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    from: cairn_uri::legacy::Legacy,
    read: impl Future<Output = T>,
) -> T {
    REDIRECT
        .scope(Cell::new(Some(from)), async {
            let result = read.await;
            if let Some(redirect) = take_redirect() {
                let mut timing = SearchTiming::starting_at(Instant::now());
                timing.web.redirect = Some(redirect);
                timing.web.status = Some("failed");
                record_web(orch, request, timing, Vec::new());
            }
            result
        })
        .await
}

fn take_redirect() -> Option<cairn_uri::legacy::Legacy> {
    REDIRECT.try_with(Cell::take).ok().flatten()
}

pub(super) fn record_web(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    timing: SearchTiming,
    results: Vec<StoredResult>,
) -> Option<i64> {
    let records = orch.search_records();
    let Some(id) = records.mint(&orch.db.local) else {
        reads::record_call(orch.db.local.clone(), timing.web.call);
        return None;
    };
    if let Some(run_id) = request.run_id.as_deref() {
        records.remember(run_id, id, &results);
    }
    reads::record(
        orch.db.local.clone(),
        records.clone(),
        SearchRecord {
            id,
            created_at: reads::now_ms(),
            scope_kind: "web",
            mode: Mode::Web,
            total_ms: timing.total_ms(),
            hits: results.len(),
            run_id: request.run_id.clone(),
            project_id: None,
            scope_uri: "cairn://search/web".to_string(),
            query: String::new(),
            filters: String::new(),
            results,
            timing,
        },
    );
    Some(id)
}

use cairn_uri::CairnResource;

use crate::mcp::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use crate::resource_support::paging::{ReadLimits, RecordPage};

pub enum SearchPlace<'a> {
    Here(&'a CairnResource),
    Project(&'a CairnResource),
    Workspace,
    Web,
}

pub async fn run(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    place: SearchPlace<'_>,
    params: &[QueryParam],
) -> Result<RecordPage, String> {
    let resource = match place {
        SearchPlace::Here(resource) | SearchPlace::Project(resource) => resource,
        SearchPlace::Workspace => &CairnResource::WorkspaceSearch,
        SearchPlace::Web => {
            if let Some(param) = params
                .iter()
                .find(|param| !["q", "limit", "offset"].contains(&param.key.as_str()))
            {
                return Err(format!(
                    "'{}' is not a web search key; cairn://search/web takes q, limit, offset",
                    param.key
                ));
            }
            let query = params
                .iter()
                .find(|param| param.key == "q")
                .map(|param| param.value.trim())
                .filter(|value| !value.is_empty())
                .ok_or("Web search needs q=QUERY")?;
            let offset = super::resource::parse_offset(params, None, "")?;
            let limit = super::resource::parse_limit(params, ReadLimits::Paged, 10, usize::MAX)?
                .unwrap_or(10);
            let mut timing = SearchTiming::starting_at(Instant::now());
            timing.web.redirect = take_redirect();
            return match super::web::run(
                orch,
                request,
                query,
                offset,
                limit,
                false,
                &mut timing.web,
            )
            .await
            {
                Ok(mut reply) => {
                    let available = reply.results.len();
                    let id = record_web(orch, request, timing, reply.results);
                    if let Some(id) = id.filter(|_| reply.provider.is_some()) {
                        let address = cairn_uri::build_stored_search_uri(id);
                        let end = reply.page.body.find('\n').unwrap_or(reply.page.body.len());
                        reply
                            .page
                            .body
                            .insert_str(end, &format!(" · kept at {address}"));
                        if offset.saturating_add(reply.page.shown) < available {
                            reply.page.continue_at = Some(format!("{address}?limit={limit}"));
                        }
                    }
                    Ok(reply.page)
                }
                Err(error) => {
                    record_web(orch, request, timing, Vec::new());
                    Err(error)
                }
            };
        }
    };
    super::resource::local_page(orch, request, resource, params).await
}
