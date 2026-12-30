use super::reads::{
    self, Mode, SearchCall, SearchRecord, SearchTiming, StoredResult, TreeSearched,
};
use cairn_common::query::QueryParam;
use cairn_common::search_call::Tree;
use std::{cell::Cell, future::Future, sync::Arc, time::Instant};
use tokio::sync::OnceCell;

tokio::task_local! {
    static REDIRECT: Cell<Option<cairn_uri::legacy::Legacy>>;
    static BATCH: SearchBatch;
}

#[derive(Clone)]
pub struct SearchBatch {
    call: SearchCall,
    pub(super) files: Arc<OnceCell<super::grant::RunFiles>>,
}

impl SearchBatch {
    // WHY: one batch serves one request, so its items share a file scope that no other caller sees.
    pub fn new(carrier: super::Carrier, batch_size: usize) -> Self {
        Self {
            call: SearchCall {
                carrier,
                batch_size,
            },
            files: Arc::default(),
        }
    }

    pub async fn hold<T>(&self, search: impl Future<Output = T>) -> T {
        BATCH.scope(self.clone(), search).await
    }
}

pub(super) fn current_batch() -> Option<SearchBatch> {
    BATCH.try_with(SearchBatch::clone).ok()
}

pub(super) fn current_call() -> SearchCall {
    BATCH.try_with(|batch| batch.call).unwrap_or_default()
}

// WHY: Keep translation provenance out of caller-controlled query parameters.
pub async fn with_redirect<T>(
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
                if redirect == cairn_uri::legacy::Legacy::WebSearch {
                    timing.web.status = Some("failed");
                    record_web(orch, request, timing, Vec::new());
                } else {
                    record_failed(orch, request, timing, redirect);
                }
            }
            result
        })
        .await
}

pub(super) fn take_redirect() -> Option<cairn_uri::legacy::Legacy> {
    REDIRECT.try_with(Cell::take).ok().flatten()
}

pub fn redirecting() -> bool {
    REDIRECT
        .try_with(|from| from.get().is_some())
        .unwrap_or(false)
}

fn record_failed(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    timing: SearchTiming,
    from: cairn_uri::legacy::Legacy,
) {
    use cairn_uri::legacy::Legacy;
    let records = orch.search_records();
    let Some(id) = reads::mint(records, &orch.db.local) else {
        return;
    };
    let (scope_kind, mode) = match from {
        Legacy::DirectoryGrep => ("files", Mode::Pattern),
        Legacy::DirectoryGlob => ("files", Mode::Names),
        Legacy::DirectoryAst => ("files", Mode::Structure),
        Legacy::SearchAddress | Legacy::WebSearch => ("project", Mode::Lexical),
    };
    reads::record(
        orch.db.local.clone(),
        records.clone(),
        SearchRecord {
            id,
            created_at: reads::now_ms(),
            scope_kind,
            mode,
            total_ms: timing.total_ms(),
            hits: 0,
            run_id: request.run_id.clone(),
            project_id: None,
            scope_uri: String::new(),
            query: String::new(),
            filters: String::new(),
            results: Vec::new(),
            section: Vec::new(),
            tree: None,
            timing,
        },
    );
}

pub(super) fn record_web(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    timing: SearchTiming,
    results: Vec<StoredResult>,
) -> Option<i64> {
    let records = orch.search_records();
    let Some(id) = reads::mint(records, &orch.db.local) else {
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
            section: Vec::new(),
            tree: None,
            timing,
        },
    );
    Some(id)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TreeEngine {
    Pattern,
    Structure,
    Names,
}

pub struct TreeSearch {
    pub engine: TreeEngine,
    pub sought: String,
    pub scope_uri: String,
    pub filters: String,
    pub project_id: Option<String>,
    pub revision: Option<String>,
    pub offset: usize,
    pub files: usize,
    pub uris: Vec<String>,
    pub started: Instant,
}

pub(super) const MAX_KEPT_MATCHES: usize = 10_000;

pub fn keep_tree_search(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    found: TreeSearch,
) -> Option<i64> {
    let records = orch.search_records();
    let id = reads::mint(records, &orch.db.local)?;
    let hits = found.uris.len();
    let first = if found.offset >= MAX_KEPT_MATCHES {
        found.offset.min(hits)
    } else {
        0
    };
    let results: Vec<StoredResult> = found
        .uris
        .into_iter()
        .skip(first)
        .take(MAX_KEPT_MATCHES)
        .map(|uri| StoredResult {
            uri,
            kind: super::grant::FILE_KIND.to_string(),
        })
        .collect();
    if let Some(run_id) = request.run_id.as_deref() {
        records.remember_from(run_id, id, first, &results, found.revision.as_deref());
    }
    let mut timing = SearchTiming::starting_at(found.started);
    timing.web.redirect = take_redirect();
    reads::record(
        orch.db.local.clone(),
        records.clone(),
        SearchRecord {
            id,
            created_at: reads::now_ms(),
            scope_kind: "files",
            mode: match found.engine {
                TreeEngine::Pattern => Mode::Pattern,
                TreeEngine::Structure => Mode::Structure,
                TreeEngine::Names => Mode::Names,
            },
            total_ms: timing.total_ms(),
            hits,
            run_id: request.run_id.clone(),
            project_id: found.project_id,
            scope_uri: found.scope_uri,
            query: found.sought,
            filters: found.filters,
            results,
            section: Vec::new(),
            tree: Some(TreeSearched {
                revision: found.revision,
                files: found.files,
                first,
            }),
            timing,
        },
    );
    Some(id)
}

use cairn_uri::CairnResource;

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::paging::{ReadLimits, RecordPage};

pub enum SearchPlace<'a> {
    Here(&'a CairnResource),
    Project(&'a CairnResource),
    Files(&'a CairnResource, &'a Tree, &'a str),
    Workspace,
    Web,
}

pub struct Answer {
    pub page: RecordPage,
    pub kept: Option<i64>,
}

pub async fn run(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    place: SearchPlace<'_>,
    params: &[QueryParam],
) -> Result<Answer, String> {
    let files = match &place {
        SearchPlace::Files(_, tree, replay) => Some((*tree, *replay)),
        _ => None,
    };
    let resource = match place {
        SearchPlace::Here(resource)
        | SearchPlace::Project(resource)
        | SearchPlace::Files(resource, _, _) => resource,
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
                .ok_or("Web search needs the words to search for")?;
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
                    let unavailable = timing.web.status == Some("unconfigured");
                    let available = reply.results.len();
                    let id = record_web(orch, request, timing, reply.results);
                    if unavailable {
                        return Err(reply.page.body);
                    }
                    if let Some(id) = id.filter(|_| reply.provider.is_some()) {
                        if offset.saturating_add(reply.page.shown) < available {
                            reply.page.continue_at = Some(format!(
                                "{}?limit={limit}",
                                cairn_uri::build_stored_search_uri(id)
                            ));
                        }
                    }
                    Ok(Answer {
                        page: reply.page,
                        kept: id,
                    })
                }
                Err(error) => {
                    record_web(orch, request, timing, Vec::new());
                    Err(error)
                }
            };
        }
    };
    super::resource::local_page(orch, request, resource, params, files).await
}
