use std::collections::HashMap;

use cairn_common::query::{parse_query_params, QueryParam};
use cairn_common::search_call::{parse_search_item, SearchItem};
use cairn_db::storage::{DocumentAddress, SearchDocumentMeta};
use cairn_db::turso::Value;
use cairn_uri::{build_stored_search_uri, CairnResource};

use super::grant::{self, SearchGrant};
use super::reads;
use super::resource::{format_time, parse_limit, parse_offset, row_head};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::paging::{record_end, ReadLimits, RecordPage};
use cairn_core_base::storage::{LocalDb, RowExt};

const DEFAULT_RESULTS: usize = 20;
const MAX_RESULTS: usize = 100;
const DEFAULT_SEARCHES: usize = 50;
const MAX_SEARCHES: usize = 200;

const MAX_AROUND: usize = 50;

const STORED_KEYS: &[&str] = &["offset", "limit", "around"];
const LISTING_KEYS: &[&str] = &["project", "node", "contains", "offset", "limit"];
const NODE_LISTING_KEYS: &[&str] = &["offset", "limit"];

pub async fn page(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    params: &[QueryParam],
) -> Result<RecordPage, String> {
    let address = resource.to_uri();
    let allowed = match resource {
        CairnResource::StoredSearch { .. } => STORED_KEYS,
        CairnResource::Searches => LISTING_KEYS,
        CairnResource::NodeSearches { .. } => NODE_LISTING_KEYS,
        other => return Err(format!("{} is not a kept-search resource", other.to_uri())),
    };
    if let Some(unknown) = params.iter().find(|p| !allowed.contains(&p.key.as_str())) {
        return Err(format!(
            "'{}' is not a key of {address}; it takes {}",
            unknown.key,
            allowed.join(", ")
        ));
    }
    let limits = ReadLimits::for_request(request);
    let db = &orch.db.local;
    match resource {
        CairnResource::StoredSearch { id } => stored(orch, request, *id, params, limits).await,
        CairnResource::Searches => {
            let mut filter = Listing::default();
            if let Some(key) = param(params, "project") {
                let (id, _) = super::resource::project_by_key(db, key.trim()).await?;
                filter.project_id = Some(id);
            }
            if let Some(node) = param(params, "node") {
                let listing = format!("{}/searches", node.trim().trim_end_matches('/'));
                match addressed(&listing) {
                    Some(node @ CairnResource::NodeSearches { .. }) => {
                        filter.job_id = Some(job_of(db, &node).await?);
                    }
                    _ => return Err(format!("node={node} is not a node, task or thread address")),
                }
            }
            filter.text = param(params, "contains").map(|text| text.trim().to_string());
            listing(orch, request, &address, filter, params, limits, true).await
        }
        CairnResource::NodeSearches { .. } => {
            let filter = Listing {
                job_id: Some(job_of(db, resource).await?),
                ..Listing::default()
            };
            listing(orch, request, &address, filter, params, limits, false).await
        }
        _ => unreachable!("refused above"),
    }
}

fn addressed(uri: &str) -> Option<CairnResource> {
    cairn_uri::delegate_thread_descendant(cairn_uri::parse_uri(uri)?).ok()
}

fn param<'a>(params: &'a [QueryParam], key: &str) -> Option<&'a str> {
    params
        .iter()
        .find(|p| p.key == key)
        .map(|p| p.value.as_str())
}

fn parse_around(params: &[QueryParam]) -> Result<usize, String> {
    let Some(raw) = param(params, "around") else {
        return Ok(0);
    };
    raw.trim()
        .parse::<usize>()
        .ok()
        .filter(|around| *around <= MAX_AROUND)
        .ok_or_else(|| format!("around must be a whole number of lines from 0 to {MAX_AROUND}"))
}

async fn job_of(db: &LocalDb, resource: &CairnResource) -> Result<String, String> {
    let CairnResource::NodeSearches {
        project,
        number,
        exec_seq,
        node_id,
        task_name,
    } = resource
    else {
        return Err(format!("{} names no home", resource.to_uri()));
    };
    cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id_for_read(
        db,
        project,
        *number,
        *exec_seq,
        node_id,
        task_name.as_deref(),
    )
    .await
}

struct Kept {
    id: i64,
    created_at: i64,
    scope_kind: String,
    mode: String,
    hits: i64,
    run_id: Option<String>,
    project_id: Option<String>,
    scope_uri: Option<String>,
    query: Option<String>,
    filters: Option<String>,
    stored: Option<i64>,
    revision: Option<String>,
}

const KEPT_COLUMNS: &str = "id, created_at, scope_kind, mode, hits, run_id, project_id, \
     scope_uri, query, filters, stored, revision";

fn kept_row(row: &cairn_db::turso::Row) -> cairn_core_base::storage::DbResult<Kept> {
    Ok(Kept {
        id: row.i64(0)?,
        created_at: row.i64(1)?,
        scope_kind: row.text(2)?,
        mode: row.text(3)?,
        hits: row.i64(4)?,
        run_id: row.opt_text(5)?,
        project_id: row.opt_text(6)?,
        scope_uri: row.opt_text(7)?,
        query: row.opt_text(8)?,
        filters: row.opt_text(9)?,
        stored: row.opt_i64(10)?,
        revision: row.opt_text(11)?,
    })
}

impl Kept {
    fn call(&self) -> Option<&str> {
        self.filters
            .as_deref()
            .filter(|filters| filters.starts_with('{'))
    }

    fn item(&self) -> Option<SearchItem> {
        parse_search_item(&serde_json::from_str(self.call()?).ok()?).ok()
    }

    fn default_page(&self) -> usize {
        self.item()
            .and_then(|item| item.exhaustive_page())
            .and_then(|page| usize::try_from(page).ok())
            .unwrap_or(DEFAULT_RESULTS)
    }

    fn afresh(&self, offset: usize) -> Option<String> {
        let mut item = match self.call() {
            Some(_) => self.item()?,
            None => {
                let scope = self.scope_uri.as_deref()?;
                let (address, narrowed) = scope.split_once('?').unwrap_or((scope, ""));
                let mut params = vec![QueryParam {
                    key: "q".to_string(),
                    value: self.query.clone()?,
                }];
                for query in [narrowed, self.filters.as_deref().unwrap_or_default()] {
                    params.extend(parse_query_params(query).ok()?);
                }
                super::address::item_for(&addressed(address)?, &params)?
            }
        };
        item.offset = u32::try_from(offset).ok()?;
        Some(format!("search {{\"items\":[{}]}}", item.to_json()))
    }
}

fn is_operator(request: &McpCallbackRequest) -> bool {
    use cairn_common::protocol::DispatchOrigin as Origin;
    request.run_id.is_none()
        && matches!(
            request.origin,
            None | Some(Origin::DesktopOperator | Origin::EnrolledRemoteClient { .. })
        )
}

async fn first_kept(db: &LocalDb, id: i64) -> Result<usize, String> {
    let rows = db
        .query_all(
            "SELECT COALESCE(MIN(rank), 1) - 1 FROM search_results \
             WHERE search_id = ?1 AND rank > 0",
            vec![Value::Integer(id)],
            |row| row.i64(0),
        )
        .await
        .map_err(|error| format!("Failed to read search #{id}'s results: {error}"))?;
    Ok(rows
        .first()
        .and_then(|first| usize::try_from(*first).ok())
        .unwrap_or(0))
}

async fn searcher(db: &LocalDb, run_id: Option<&str>) -> String {
    match run_id {
        None => "the operator".to_string(),
        Some(run_id) => cairn_core_base::run_context::lookup_home_uri_by_run_id(db, run_id)
            .await
            .unwrap_or_else(|_| "a run that is gone".to_string()),
    }
}

fn age(created_ms: i64) -> String {
    let seconds = (reads::now_ms() - created_ms).max(0) / 1_000;
    match seconds {
        s if s < 60 => format!("{s} s"),
        s if s < 3_600 => format!("{} min", s / 60),
        s if s < 86_400 => format!("{} h", s / 3_600),
        s => format!("{} d", s / 86_400),
    }
}

async fn kept_by_id(db: &LocalDb, id: i64) -> Result<Option<Kept>, String> {
    db.query_all(
        format!("SELECT {KEPT_COLUMNS} FROM search_reads WHERE id = ?1"),
        vec![Value::Integer(id)],
        kept_row,
    )
    .await
    .map(|rows| rows.into_iter().next())
    .map_err(|error| format!("Failed to read {}: {error}", build_stored_search_uri(id)))
}

pub(crate) async fn snapshot(
    orch: &Orchestrator,
    id: i64,
) -> Result<Option<cairn_core::address_read::SearchSnapshot>, String> {
    Ok(kept_by_id(&orch.db.local, id).await?.and_then(|kept| {
        if kept.scope_kind != "files" {
            return None;
        }
        Some(cairn_core::address_read::SearchSnapshot {
            project_id: kept.project_id?,
            revision: kept.revision?,
        })
    }))
}

async fn stored(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    id: i64,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<RecordPage, String> {
    let db = &orch.db.local;
    let address = build_stored_search_uri(id);
    let around = parse_around(params)?;
    let offset = parse_offset(params, None, "")?;
    orch.search_records().settled(id).await;
    let Some(kept) = kept_by_id(db, id).await? else {
        return Err(missing(db, orch, id).await);
    };
    let default_page = kept.default_page();
    let limit = parse_limit(params, limits, default_page, MAX_RESULTS)?.unwrap_or(default_page);
    let Some(scope_uri) = kept.scope_uri.clone() else {
        return Err(format!(
            "search #{id} was recorded before searches were kept: it has timings but no \
             query or results"
        ));
    };
    if let Some(origin) = request.api_client() {
        if let Some(refusal) =
            cairn_core::internal::callback::api_client::origin_read_target_refusal(
                origin, &scope_uri,
            )
        {
            return Err(refusal);
        }
    }
    if let Some(project_id) = kept.project_id.as_deref() {
        let exists = db
            .query_all(
                "SELECT 1 FROM projects WHERE id = ?1",
                vec![Value::Text(project_id.to_string())],
                |row| row.i64(0),
            )
            .await
            .map_err(|error| format!("Failed to read {address}: {error}"))?;
        if exists.is_empty() {
            return Err(format!(
                "search #{id} searched {scope_uri}, whose project no longer exists"
            ));
        }
    }
    reads::count_reread(db.clone(), id);

    let in_tree = kept.scope_kind == "files";
    if around > 0 && !in_tree {
        return Err(format!(
            "around shows lines of a file match, and search #{id} did not search files by pattern"
        ));
    }
    let first = if in_tree {
        first_kept(db, id).await?
    } else {
        0
    };
    let offset = offset.max(first);
    let rows = db
        .query_all(
            "SELECT rank, uri, kind, opened_at FROM search_results \
             WHERE search_id = ?1 AND rank > ?2 ORDER BY rank LIMIT ?3",
            vec![
                Value::Integer(id),
                Value::Integer(offset as i64),
                Value::Integer(i64::try_from(limit).unwrap_or(i64::MAX)),
            ],
            |row| {
                Ok(Row {
                    rank: row.i64(0)?,
                    uri: row.text(1)?,
                    kind: row.text(2)?,
                    opened: row.opt_i64(3)?.is_some(),
                })
            },
        )
        .await
        .map_err(|error| format!("Failed to read {address}'s results: {error}"))?;
    let stored = kept.stored.unwrap_or(0).max(0) as usize;
    let mut grant = grant::for_caller(request);
    if rows.iter().any(|row| row.kind == grant::FILE_KIND) {
        grant = match kept.project_id.as_deref().filter(|_| is_operator(request)) {
            Some(project) => {
                grant
                    .with_project_files(orch, project, Default::default())
                    .await
            }
            None => grant.with_file_scope(orch, request).await,
        };
    }
    if in_tree {
        let readable = match kept.project_id.as_deref() {
            Some(project) => grant.run_project.as_deref() == Some(project),
            None => {
                is_operator(request) || (request.run_id.is_some() && request.run_id == kept.run_id)
            }
        };
        if !readable && !rows.is_empty() {
            return Err(format!(
                "search #{id} searched files, and only a run of the same project may read what it found"
            ));
        }
    }
    let commit = in_tree
        .then(|| {
            rows.iter()
                .find_map(|row| TreeHit::of(&row.uri).commit)
                .or(kept.revision.as_deref())
        })
        .flatten();
    let mut text_gone = false;
    let units: Vec<String> = if in_tree {
        let mut texts = TreeTexts::open(orch, request, commit, &grant).await;
        let units = texts.render(&rows, around, &grant);
        text_gone = texts.gone;
        units
    } else {
        let documents = current_documents(orch, &rows).await?;
        rows.iter()
            .map(|row| render_row(row, documents.get(&row.uri), &grant))
            .collect()
    };

    let who = searcher(db, kept.run_id.as_deref()).await;
    let at = commit
        .map(|commit| format!(" at commit {}", reads::short_commit(commit)))
        .unwrap_or_default();
    let mut out = format!(
        "search #{id} · \"{}\" in {scope_uri}{at} · {} · taken {} ({} ago) by {who} · {stored} of {} kept",
        kept.query.as_deref().unwrap_or_default(),
        kept.mode,
        format_time(kept.created_at / 1_000),
        age(kept.created_at),
        kept.hits,
    );
    if let Some(filters) = kept
        .filters
        .as_deref()
        .filter(|f| !f.is_empty() && kept.call().is_none())
    {
        out.push_str(&format!(" · {filters}"));
    }
    if in_tree && (stored as i64) < kept.hits {
        out.push_str(&format!(
            "\nThese are {} to {} of {}; run it afresh with another `offset` for the rest.",
            first + 1,
            first + stored,
            kept.hits
        ));
    }
    if kept
        .call()
        .is_some_and(|call| call.contains(r#""output_mode":"count""#))
    {
        out.push_str(
            "\nThis lists the files that matched; their counts are in the search's own reply.",
        );
    }
    if in_tree {
        out.push_str(if (stored as i64) < kept.hits {
            "\nEach match"
        } else {
            "\nEvery match"
        });
        out.push_str(&match commit.map(reads::short_commit) {
            Some(commit) => format!(
                ", as it was in that commit. To open a file as it was, add ?branch={commit} to its address."
            ),
            None => "; these files were searched outside any commit.".to_string(),
        });
        if text_gone {
            out.push_str("\nA match whose text cannot be read back shows its line number alone.");
        }
    } else if kept.scope_kind == "web" {
        out.push_str(
            "\nThe ranking is the engine's, as it was then; each result is kept as its URL alone.",
        );
    } else {
        out.push_str("\nThe ranking is as it was then; titles and dates are as they are now.");
    }
    let mut unit_ends = Vec::with_capacity(rows.len());
    for unit in &units {
        out.push('\n');
        out.push_str(unit);
        unit_ends.push(record_end(&out));
    }
    if rows.is_empty() && stored > 0 && offset >= first + stored {
        out.push_str(&format!(
            "\nOnly {stored} results were kept; offset {offset} is past them."
        ));
        if let Some(afresh) = kept.afresh(offset) {
            out.push_str(&format!(" Run afresh from there: {afresh}"));
        }
    }
    if let Some(afresh) = kept.afresh(0) {
        out.push_str(&format!("\n\nrun afresh (a new search): {afresh}"));
    }
    if let Ok(home) = cairn_core_base::run_context::lookup_home_uri_by_run_id(
        db,
        kept.run_id.as_deref().unwrap_or_default(),
    )
    .await
    {
        out.push_str(&format!("\nthe same home's searches: {home}/searches"));
    }
    out.push('\n');
    Ok(RecordPage {
        body: out,
        noun: "results",
        offset,
        limit: Some(limit),
        shown: rows.len(),
        total: Some(first + stored),
        more: false,
        prelude_lines: None,
        unit_ends: Some(unit_ends),
        continue_at: None,
    })
}

async fn missing(db: &LocalDb, orch: &Orchestrator, id: i64) -> String {
    let highest = db
        .query_all("SELECT MAX(id) FROM search_reads", (), |row| row.opt_i64(0))
        .await
        .ok()
        .and_then(|rows| rows.into_iter().next().flatten())
        .unwrap_or(0);
    let minted = orch.search_records().minted().unwrap_or(0);
    if id > highest && id <= minted {
        format!("search #{id} was not kept: its record failed to write (or is still being written)")
    } else {
        format!("search #{id} is not kept: no search had that id, or it was evicted after 30 days")
    }
}

struct Row {
    rank: i64,
    uri: String,
    kind: String,
    opened: bool,
}

const MAX_LINE_CHARS: usize = 300;

fn clipped(line: &str) -> String {
    match line.char_indices().nth(MAX_LINE_CHARS) {
        Some((end, _)) => format!("{}…", &line[..end]),
        None => line.to_string(),
    }
}

struct TreeHit<'a> {
    path: &'a str,
    commit: Option<&'a str>,
    line: Option<usize>,
}

impl<'a> TreeHit<'a> {
    fn of(uri: &'a str) -> Self {
        let address = uri.strip_prefix("file:").unwrap_or(uri);
        let (path, query) = address.split_once('?').unwrap_or((address, ""));
        let key = |name: &str| {
            query
                .split('&')
                .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
        };
        Self {
            path,
            commit: key("branch"),
            line: key("offset").and_then(|offset| offset.parse().ok()),
        }
    }
}

struct TreeTexts {
    repository: Option<std::path::PathBuf>,
    commit: Option<String>,
    files: HashMap<String, Option<String>>,
    scrubber: super::resource::Scrubber,
    gone: bool,
}

impl TreeTexts {
    async fn open(
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        commit: Option<&str>,
        grant: &SearchGrant,
    ) -> Self {
        let own = cairn_core::internal::runs::branch::resolve_current_for_read(orch, request)
            .await
            .ok()
            .map(|coordinate| coordinate.object_repository_path);
        Self {
            repository: own.or_else(|| grant.files.as_ref().map(|files| files.checkout.clone())),
            commit: commit.map(str::to_string),
            files: HashMap::new(),
            scrubber: super::resource::Scrubber::new(),
            gone: false,
        }
    }

    fn render(&mut self, rows: &[Row], around: usize, grant: &SearchGrant) -> Vec<String> {
        let hits: Vec<TreeHit> = rows.iter().map(|row| TreeHit::of(&row.uri)).collect();
        let mut units = Vec::with_capacity(rows.len());
        let mut unprinted: Option<usize> = None;
        for (index, hit) in hits.iter().enumerate() {
            if grant
                .files
                .as_ref()
                .is_some_and(|files| files.refuses(hit.path))
            {
                units.push("(hidden: this path is not readable)".to_string());
                unprinted = None;
                continue;
            }
            let same_file = |other: &&TreeHit| other.path == hit.path;
            let heading = || {
                let run = hits[index..].iter().take_while(same_file).count();
                let opened = rows[index..index + run].iter().any(|row| row.opened);
                let opened = if opened { " · opened" } else { "" };
                format!("file:{}{opened}", hit.path)
            };
            let Some(line) = hit.line else {
                units.push(heading());
                unprinted = None;
                continue;
            };
            let from = index
                .checked_sub(1)
                .and_then(|previous| hits.get(previous))
                .filter(same_file)
                .and(unprinted);
            let mut unit = String::new();
            if from.is_none() {
                if index > 0 {
                    unit.push('\n');
                }
                unit.push_str(&heading());
                unit.push('\n');
            }
            let start = line.saturating_sub(around).max(from.unwrap_or(0)).min(line);
            let end = hits
                .get(index + 1)
                .filter(same_file)
                .and_then(|next| next.line)
                .map_or(line + around, |next| {
                    (line + around).min(next.saturating_sub(1))
                })
                .max(line);
            if around > 0 && from.is_some_and(|from| start > from) {
                unit.push_str("--\n");
            }
            unit.push_str(&self.lines(hit.path, start, line, end));
            units.push(unit);
            unprinted = Some(end + 1);
        }
        units
    }

    fn lines(&mut self, path: &str, start: usize, matched: usize, end: usize) -> String {
        let window: Vec<String> = self
            .file(path)
            .map(|text| {
                text.lines()
                    .skip(start)
                    .take(end - start + 1)
                    .map(clipped)
                    .collect()
            })
            .unwrap_or_default();
        if window.len() <= matched - start {
            self.gone = true;
            return format!("{}:", matched + 1);
        }
        window
            .iter()
            .enumerate()
            .map(|(position, text)| {
                let line = start + position;
                let mark = if line == matched { ':' } else { '-' };
                format!("{}{mark}{}", line + 1, self.scrubber.scrub(text))
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn file(&mut self, path: &str) -> Option<&str> {
        let repository = self.repository.clone()?;
        let commit = self.commit.clone()?;
        self.files
            .entry(path.to_string())
            .or_insert_with(|| {
                let bytes = cairn_core_base::git::object_read::ObjectReadService::new(
                    repository,
                    commit,
                    path.to_string(),
                )
                .ok()?
                .bytes()
                .ok()?;
                String::from_utf8(bytes).ok()
            })
            .as_deref()
    }
}

fn render_row(row: &Row, document: Option<&SearchDocumentMeta>, grant: &SearchGrant) -> String {
    let rank = row.rank;
    if grant.excludes(&row.kind) {
        return format!("{rank}. (hidden: not readable by this client)");
    }
    let opened = if row.opened { " · opened" } else { "" };
    if row.kind == "web" {
        return format!("{rank}. {} · web · external text{opened}", row.uri);
    }
    match document {
        Some(document) => format!(
            "{rank}. {}{opened}",
            row_head(
                &row.uri,
                &row.kind,
                &document.title,
                document.created_at,
                &[]
            )
        ),
        None => format!(
            "{rank}. {} · {} · (gone: no longer indexed){opened}",
            row.uri, row.kind
        ),
    }
}

async fn current_documents(
    orch: &Orchestrator,
    rows: &[Row],
) -> Result<HashMap<String, SearchDocumentMeta>, String> {
    let mut resolver = Resolver {
        db: &orch.db.local,
        projects: HashMap::new(),
        threads: HashMap::new(),
    };
    let mut by_key: Vec<(String, String)> = Vec::new();
    let mut by_address: Vec<(String, Vec<DocumentAddress>)> = Vec::new();
    for row in rows.iter().filter(|row| row.kind != "web") {
        match resolver.locate(&row.kind, &row.uri).await? {
            Located::Key(key) => by_key.push((row.uri.clone(), key)),
            Located::At(addresses) => by_address.push((row.uri.clone(), addresses)),
        }
    }
    let index = &orch.db.search_index();
    let keys: Vec<String> = by_key.iter().map(|(_, key)| key.clone()).collect();
    let keyed = index
        .document_metadata(&keys)
        .await
        .map_err(|error| format!("Search metadata lookup failed: {error}"))?;
    let all: Vec<DocumentAddress> = by_address
        .iter()
        .flat_map(|(_, addresses)| addresses.iter().cloned())
        .collect();
    let found = index
        .documents_at(&all)
        .await
        .map_err(|error| format!("Search metadata lookup failed: {error}"))?;
    let mut out = HashMap::new();
    for (uri, key) in by_key {
        if let Some(document) = keyed.get(&key) {
            out.insert(uri, document.clone());
        }
    }
    for (uri, addresses) in by_address {
        if let Some(document) = addresses.iter().find_map(|address| found.get(address)) {
            out.insert(uri, document.clone());
        }
    }
    Ok(out)
}

enum Located {
    Key(String),
    At(Vec<DocumentAddress>),
}

// WHY: a document filed under a top-level thread can have a tail that reads as a child thread's name.
fn thread_homes(uri: &str) -> Vec<cairn_uri::ThreadHome> {
    let owner = std::iter::successors(Some(uri.to_string()), |uri| {
        cairn_uri::nearest_ancestor(uri)
    })
    .find_map(|uri| cairn_uri::owning_thread_home(&cairn_uri::parse_uri(&uri)?));
    let parent = owner.as_ref().and_then(cairn_uri::ThreadHome::parent_home);
    owner.into_iter().chain(parent).collect()
}

struct Resolver<'a> {
    db: &'a LocalDb,
    projects: HashMap<String, Option<String>>,
    threads: HashMap<(String, String), Option<String>>,
}

impl Resolver<'_> {
    async fn locate(&mut self, kind: &str, uri: &str) -> Result<Located, String> {
        use cairn_core::models::SearchContentType;
        let Some(rest) = uri.strip_prefix("cairn://p/") else {
            if kind == "notice" {
                return self
                    .record(
                        SearchContentType::Notice,
                        "SELECT id FROM resource_notices WHERE resource_uri = ?1
                          ORDER BY created_at DESC LIMIT 1",
                        Value::Text(uri.to_string()),
                    )
                    .await;
            }
            if let Some(CairnResource::Request { id }) = cairn_uri::parse_uri(uri) {
                return match id.parse::<i64>() {
                    Ok(number) => {
                        self.record(
                            SearchContentType::Request,
                            "SELECT id FROM requests WHERE number = ?1",
                            Value::Integer(number),
                        )
                        .await
                    }
                    Err(_) => Ok(Located::Key(cairn_db::storage::source_key(
                        &SearchContentType::Request,
                        &id,
                    ))),
                };
            }
            return Ok(match cairn_uri::parse_uri(uri) {
                Some(CairnResource::Post { id }) => Located::Key(cairn_db::storage::source_key(
                    &SearchContentType::Post,
                    &id.to_string(),
                )),
                Some(CairnResource::PostComment { comment_id, .. }) => {
                    Located::Key(cairn_db::storage::source_key(
                        &SearchContentType::PostComment,
                        &comment_id.to_string(),
                    ))
                }
                _ => Located::At(vec![DocumentAddress {
                    project_id: String::new(),
                    thread_id: None,
                    uri_base: "absolute".to_string(),
                    uri_tail: uri.to_string(),
                }]),
            });
        };
        let key = rest.split(['/', '?']).next().unwrap_or_default();
        let Some(project_id) = self.project(key).await? else {
            return Ok(Located::At(Vec::new()));
        };
        let uri = &cairn_uri::canonicalize_uri_identity(uri);
        let tail = &uri[cairn_uri::build_project_uri(key).len()..];
        let mut out = Vec::new();
        for home in thread_homes(uri) {
            if let Some(thread_id) = self.thread(&project_id, &home).await? {
                let thread_prefix = cairn_uri::build_thread_uri(key, &home);
                if let Some(thread_tail) = uri.strip_prefix(&thread_prefix) {
                    out.push(DocumentAddress {
                        project_id: project_id.clone(),
                        thread_id: Some(thread_id),
                        uri_base: "thread".to_string(),
                        uri_tail: thread_tail.to_string(),
                    });
                }
            }
        }
        out.push(DocumentAddress {
            project_id,
            thread_id: None,
            uri_base: "project".to_string(),
            uri_tail: tail.to_string(),
        });
        Ok(Located::At(out))
    }

    async fn record(
        &self,
        content_type: cairn_core::models::SearchContentType,
        sql: &'static str,
        value: Value,
    ) -> Result<Located, String> {
        let id = self
            .db
            .query_opt(sql, vec![value], |row| row.text(0))
            .await
            .map_err(|error| format!("Failed to resolve a kept result: {error}"))?;
        Ok(match id {
            Some(id) => Located::Key(cairn_db::storage::source_key(&content_type, &id)),
            None => Located::At(Vec::new()),
        })
    }

    async fn project(&mut self, key: &str) -> Result<Option<String>, String> {
        if let Some(found) = self.projects.get(key) {
            return Ok(found.clone());
        }
        let found = super::resource::project_by_key(self.db, key)
            .await
            .ok()
            .map(|(id, _)| id);
        self.projects.insert(key.to_string(), found.clone());
        Ok(found)
    }

    async fn thread(
        &mut self,
        project_id: &str,
        home: &cairn_uri::ThreadHome,
    ) -> Result<Option<String>, String> {
        let cache_key = (project_id.to_string(), home.path());
        if let Some(found) = self.threads.get(&cache_key) {
            return Ok(found.clone());
        }
        let found =
            cairn_core_base::threads::address::thread_id_in_project(self.db, project_id, home)
                .await
                .map_err(|error| format!("Failed to resolve a kept result's thread: {error}"))?;
        self.threads.insert(cache_key, found.clone());
        Ok(found)
    }
}

#[derive(Default)]
struct Listing {
    project_id: Option<String>,
    job_id: Option<String>,
    text: Option<String>,
}

#[allow(clippy::too_many_arguments)]
async fn listing(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    address: &str,
    filter: Listing,
    params: &[QueryParam],
    limits: ReadLimits,
    name_searcher: bool,
) -> Result<RecordPage, String> {
    let db = &orch.db.local;
    let limit = parse_limit(params, limits, DEFAULT_SEARCHES, MAX_SEARCHES)?;
    let offset = parse_offset(params, None, "")?;
    let mut clauses = vec!["scope_uri IS NOT NULL".to_string()];
    if request.api_client().is_some() {
        clauses.push("scope_kind NOT IN ('web', 'files')".to_string());
    }
    let mut values = Vec::new();
    if let Some(job_id) = filter.job_id {
        values.push(Value::Text(job_id));
        clauses.push(format!("job_id = ?{}", values.len()));
    }
    if let Some(project_id) = filter.project_id {
        values.push(Value::Text(project_id));
        clauses.push(format!("project_id = ?{}", values.len()));
    }
    if let Some(text) = filter.text.filter(|text| !text.is_empty()) {
        values.push(Value::Text(text.to_lowercase()));
        clauses.push(format!("instr(lower(query), ?{}) > 0", values.len()));
    }
    let fetch = limit.map_or(i64::MAX, |limit| limit as i64 + 1);
    values.push(Value::Integer(fetch));
    values.push(Value::Integer(offset as i64));
    let sql = format!(
        "SELECT {KEPT_COLUMNS} FROM search_reads WHERE {} \
         ORDER BY created_at DESC, id DESC LIMIT ?{} OFFSET ?{}",
        clauses.join(" AND "),
        values.len() - 1,
        values.len()
    );
    let mut rows = db
        .query_all(sql, values, kept_row)
        .await
        .map_err(|error| format!("Failed to read {address}: {error}"))?;
    let more = limit.is_some_and(|limit| rows.len() > limit);
    if let Some(limit) = limit {
        rows.truncate(limit);
    }
    let mut out = format!("kept searches, newest first ({address})");
    let mut unit_ends = Vec::with_capacity(rows.len());
    for kept in &rows {
        let mut line = format!(
            "\n{}   \"{}\" in {} · {} · {} · {} of {} kept",
            build_stored_search_uri(kept.id),
            kept.query.as_deref().unwrap_or_default(),
            kept.scope_uri.as_deref().unwrap_or_default(),
            kept.mode,
            format_time(kept.created_at / 1_000),
            kept.stored.unwrap_or(0),
            kept.hits,
        );
        if name_searcher {
            line.push_str(&format!(
                " · by {}",
                searcher(db, kept.run_id.as_deref()).await
            ));
        }
        out.push_str(&line);
        unit_ends.push(record_end(&out));
    }
    if rows.is_empty() {
        out.push_str("\nNo kept searches match.");
    }
    out.push('\n');
    Ok(RecordPage {
        body: out,
        noun: "searches",
        offset,
        limit,
        shown: rows.len(),
        total: None,
        more,
        prelude_lines: None,
        unit_ends: Some(unit_ends),
        continue_at: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::read::{NaturalUnit, ReadSegment, SegmentKind, SegmentMeta};
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_db::storage::SearchIndex;
    use std::sync::Arc;

    fn request(run_id: &str) -> McpCallbackRequest {
        McpCallbackRequest {
            cwd: "/tmp".to_string(),
            run_id: Some(run_id.to_string()),
            tool: "read".to_string(),
            payload: serde_json::Value::Null,
            tool_use_id: None,
            callback_id: None,
            thread_id: None,
            answer_bound_ms: None,
            origin: None,
        }
    }

    fn params(query: &str) -> Vec<QueryParam> {
        cairn_common::query::parse_query_params(query).unwrap()
    }

    fn ranks(body: &str) -> Vec<String> {
        body.lines()
            .filter(|line| {
                line.split_once(". ")
                    .is_some_and(|(n, _)| n.parse::<u32>().is_ok())
            })
            .map(str::to_string)
            .collect()
    }

    async fn eventually<T: Send + 'static>(
        db: &LocalDb,
        sql: &str,
        map: impl Fn(&cairn_db::turso::Row) -> cairn_core_base::storage::DbResult<T>
            + Send
            + Clone
            + 'static,
    ) -> Vec<T> {
        for _ in 0..300 {
            let rows = db.query_all(sql, (), map.clone()).await.unwrap();
            if !rows.is_empty() {
                return rows;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("no rows for {sql}");
    }

    #[tokio::test]
    async fn a_table_found_beside_the_records_is_recorded_and_its_open_marked() {
        let config = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(config.path().join("tables.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('pa', 'w', 'A', 'a', '/tmp/a', 1, 1);
             INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
               VALUES ('i7', 'pa', 7, 'tool_invocations grows', 1, 1);",
        )
        .await
        .unwrap();
        let index = Arc::new(SearchIndex::open_or_create(config.path().join("index")).unwrap());
        crate::search::sources::register(&index);
        index.rebuild(&db).await.unwrap();
        let db = Arc::new(db);
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(db.clone(), index.clone())),
            Arc::new(TestServicesBuilder::new().build()),
            config.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        reads::reserved(orch.search_records(), &db).await;
        let table = "cairn://db?table=tool_invocations";
        let search = CairnResource::ProjectSearch {
            project: "a".to_string(),
        };
        let query = params("q=tool_invocations");
        let live = super::super::resource::page(&orch, &request("run-1"), &search, &query)
            .await
            .unwrap();
        assert!(live.body.starts_with("1. cairn://p/a/7"), "{}", live.body);
        assert!(live.body.contains(table), "{}", live.body);

        let node = cairn_uri::parse_uri("cairn://p/a/7/1/builder/search").unwrap();
        for (scope, query) in [
            (&node, "q=tool_invocations"),
            (&node, "q=tool_invocations&kind=db_table"),
            (
                &CairnResource::WorkspaceSearch,
                "q=tool_invocations&project=a",
            ),
        ] {
            let found =
                super::super::resource::page(&orch, &request("run-3"), scope, &params(query))
                    .await
                    .unwrap();
            assert!(found.body.contains(table), "{query}: {}", found.body);
        }
        let narrowed = params("q=tool_invocations&kind=db_table&issue=7");
        let narrowed = super::super::resource::page(&orch, &request("run-3"), &search, &narrowed)
            .await
            .unwrap();
        assert!(!narrowed.body.contains(table), "{}", narrowed.body);

        let alone = super::super::resource::page(
            &orch,
            &request("run-4"),
            &search,
            &params("q=tool_invocations&kind=db_table&limit=3"),
        )
        .await
        .unwrap();
        let described = format!(". {table}  tool_invocations: One row per tool call");
        assert!(alone.body.contains(&described), "{}", alone.body);
        let id: i64 = alone
            .continue_at
            .as_deref()
            .and_then(|at| at.strip_prefix("cairn://searches/"))
            .and_then(|rest| rest.split('?').next())
            .and_then(|id| id.parse().ok())
            .unwrap();
        let sql: &'static str =
            Box::leak(format!("SELECT id FROM search_reads WHERE id = {id}").into_boxed_str());
        eventually(&db, sql, |row| row.i64(0)).await;
        let kept = page(
            &orch,
            &request("run-4"),
            &CairnResource::StoredSearch { id },
            &params(""),
        )
        .await
        .unwrap();
        assert!(kept.body.contains(&described), "{}", kept.body);
        assert!(!kept.body.contains("(gone"), "{}", kept.body);

        let enrolled = cairn_db::storage::served_api::ServedApiClient {
            id: "cli_00aa".into(),
            workspace_id: "default".into(),
            name: "outside".into(),
            key_hash: "unused".into(),
            key_hint: None,
            source: "minted".into(),
            created_at: 1,
            revoked_at: None,
            revoked_by: None,
        };
        let mut client = McpCallbackRequest {
            run_id: None,
            ..request("run-1")
        };
        cairn_core::internal::callback::api_client::bind(
            &mut client,
            cairn_core::internal::callback::api_client::origin(&enrolled).unwrap(),
        );
        for query in ["q=tool_invocations", "q=tool_invocations&kind=db_table"] {
            let outside =
                super::super::resource::page(&orch, &client, &search, &params(query)).await;
            assert!(
                !outside
                    .map_or_else(|error| error, |page| page.body)
                    .contains(table),
                "a client refused the database is shown no table"
            );
        }

        let segment = ReadSegment {
            body: String::new(),
            affordance: None,
            images: Vec::new(),
            history: None,
            meta: SegmentMeta::new(
                format!("{table}&format=json"),
                SegmentKind::Resource,
                NaturalUnit::Record,
                cairn_common::read::BodyFormat::Text,
            ),
        };
        crate::search::opened::mark_opened_results(&orch, &request("run-1"), "run-1", &[segment])
            .await;
        let opened = eventually(
            &db,
            "SELECT s.stored, r.rank, r.uri, r.kind FROM search_results r \
             JOIN search_reads s ON s.id = r.search_id WHERE r.opened_at IS NOT NULL",
            |row| Ok((row.i64(0)?, row.i64(1)?, row.text(2)?, row.text(3)?)),
        )
        .await;
        let [(stored, rank, uri, kind)] = opened.as_slice() else {
            panic!("{opened:?}");
        };
        assert_eq!(
            (*stored, uri.as_str(), kind.as_str()),
            (1, table, "db_table")
        );
        assert!(
            *rank < 0,
            "a section place ranks apart from the records: {rank}"
        );
    }

    #[test]
    fn a_kept_address_names_its_thread_and_that_threads_parent() {
        let top = cairn_uri::ThreadHome::top("general");
        let child = cairn_uri::ThreadHome::nested("general", "latency");
        for (uri, homes) in [
            ("cairn://p/a/t/general/db/notes/1?x=1", vec![top.clone()]),
            ("cairn://p/a/general/chat", vec![top.clone()]),
            ("cairn://p/a/t/general/Unparsed", vec![top.clone()]),
            (
                "cairn://p/a/t/general/latency/chat",
                vec![child.clone(), top.clone()],
            ),
            ("cairn://p/a/general/latency", vec![child, top]),
            ("cairn://p/a/7/1/builder/chat", Vec::new()),
            ("cairn://p/a/issues", Vec::new()),
        ] {
            assert_eq!(super::thread_homes(uri), homes, "{uri}");
        }
    }

    #[tokio::test]
    async fn kept_requests_and_notices_are_still_found() {
        let config = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(config.path().join("stored-text.db"))
            .await
            .unwrap();
        db.execute_script(
            r#"INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
               INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('pa', 'w', 'A', 'a', '/tmp/a', 1, 1);
               INSERT INTO request_cohorts(id, workspace_id, kind, state, created_at, updated_at)
                 VALUES ('cohort', 'w', 'fenced_command', 'open', 10, 10);
               INSERT INTO requests(id, workspace_id, kind, target, target_identity, cohort_id, state,
                                    created_at, updated_at, number)
                 VALUES ('request', 'w', 'fenced_command', '{"project_id":"pa","command":"echo quill"}',
                         'fixture', 'cohort', 'open', 10, 10, 41);
               INSERT INTO resource_notices(id, project_id, resource_uri, author, text, created_at)
                 VALUES ('n-machine', 'pa', 'cairn://executors/bench', 'operator', 'quill bench', 10),
                        ('n-rebase', 'pa', 'cairn://p/a/7/1/builder/rebase', 'operator', 'quill one', 11),
                        ('n-pattern', 'pa', 'cairn://p/a/*/*/*/rebase', 'operator', 'quill all', 12);"#,
        )
        .await
        .unwrap();
        let index = Arc::new(SearchIndex::open_or_create(config.path().join("index")).unwrap());
        index.rebuild(&db).await.unwrap();
        let db = Arc::new(db);
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(db.clone(), index.clone())),
            Arc::new(TestServicesBuilder::new().build()),
            config.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        reads::reserved(orch.search_records(), &db).await;
        super::super::resource::page(
            &orch,
            &request("run-1"),
            &CairnResource::ProjectSearch {
                project: "a".to_string(),
            },
            &params("q=quill"),
        )
        .await
        .unwrap();
        let id = eventually(&db, "SELECT id FROM search_reads", |row| row.i64(0)).await[0];
        let kept = page(
            &orch,
            &request("run-1"),
            &CairnResource::StoredSearch { id },
            &params(""),
        )
        .await
        .unwrap()
        .body;
        for uri in [
            "cairn://requests/41",
            "cairn://executors/bench",
            "cairn://p/a/7/1/builder/rebase",
            "cairn://p/a/notices",
        ] {
            assert!(kept.contains(uri), "{uri}: {kept}");
        }
        assert!(!kept.contains("(gone"), "{kept}");
    }

    #[tokio::test]
    async fn a_search_is_kept_read_back_unchanged_and_marked_where_it_was_opened() {
        let config = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(config.path().join("stored.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('pa', 'w', 'A', 'a', '/tmp/a', 1, 1);
             INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
               VALUES ('i7', 'pa', 7, 'quill feathers', 1, 1),
                      ('i8', 'pa', 8, 'quill pens quill', 2, 2),
                      ('i9', 'pa', 9, 'quill ink', 3, 3);",
        )
        .await
        .unwrap();
        let index = Arc::new(SearchIndex::open_or_create(config.path().join("index")).unwrap());
        index.rebuild(&db).await.unwrap();
        let db = Arc::new(db);
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(db.clone(), index.clone())),
            Arc::new(TestServicesBuilder::new().build()),
            config.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        reads::reserved(orch.search_records(), &db).await;
        let project_search = CairnResource::ProjectSearch {
            project: "a".to_string(),
        };

        let live = super::super::resource::page(
            &orch,
            &request("run-1"),
            &project_search,
            &params("q=quill&limit=1"),
        )
        .await
        .unwrap();
        let id: i64 = live
            .continue_at
            .as_deref()
            .and_then(|at| at.strip_prefix("cairn://searches/"))
            .and_then(|rest| rest.split('?').next())
            .and_then(|id| id.parse().ok())
            .unwrap_or_else(|| panic!("{}", live.body));
        assert!(!live.body.contains("cairn://searches/"), "{}", live.body);
        assert!(live.body.starts_with("1. "), "{}", live.body);
        let names = super::super::resource::Names::load(&db).await.unwrap();
        let projects = ["pa".to_string()];
        let lane = |depth| {
            super::super::resource::lexical(
                &index,
                &names,
                "quill",
                cairn_core::models::SearchFilters {
                    limit: Some(depth),
                    ..Default::default()
                },
                &projects,
            )
        };
        assert!(!lane(2).await.unwrap().complete());
        assert!(lane(3).await.unwrap().complete());
        assert_eq!(
            live.total,
            Some(3),
            "a complete lexical read states its total"
        );
        assert_eq!(
            live.continue_at.as_deref(),
            Some(format!("cairn://searches/{id}?limit=1").as_str()),
            "page 2 continues the kept ranking"
        );

        let record = eventually(
            &db,
            "SELECT query, query_key, scope_uri, stored, run_id FROM search_reads",
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.i64(3)?,
                    row.opt_text(4)?,
                ))
            },
        )
        .await;
        assert_eq!(
            record,
            vec![(
                "quill".to_string(),
                "quill".to_string(),
                "cairn://p/a/search".to_string(),
                3,
                Some("run-1".to_string())
            )]
        );
        let kept: Vec<(i64, String)> = db
            .query_all(
                "SELECT rank, uri FROM search_results ORDER BY rank",
                (),
                |row| Ok((row.i64(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(kept.len(), 3);
        assert!(
            live.body.contains(&format!("1. {}", kept[0].1)),
            "the reply's first hit is rank 1: {}",
            live.body
        );

        let stored = CairnResource::StoredSearch { id };
        let read = |query: &'static str| {
            let orch = &orch;
            let stored = &stored;
            async move {
                page(orch, &request("run-2"), stored, &params(query))
                    .await
                    .unwrap()
                    .body
            }
        };
        let whole = read("").await;
        assert!(
            whole.contains(r#"search {"items":[{"query":"quill","scope":"cairn://p/a"}]}"#),
            "{whole}"
        );
        let first = ranks(&whole);
        assert_eq!(first.len(), 3, "{first:?}");
        for (line, (rank, uri)) in first.iter().zip(&kept) {
            assert!(
                line.starts_with(&format!("{rank}. {uri}  quill")) && !line.contains("issue ·"),
                "{line}"
            );
        }
        assert_eq!(ranks(&read("").await), first, "the same twice");
        assert_eq!(
            ranks(&read("offset=1&limit=1").await),
            vec![first[1].clone()],
            "page 2 of the record is rank 2"
        );

        let segment = |uri: String| ReadSegment {
            body: String::new(),
            affordance: None,
            images: Vec::new(),
            history: None,
            meta: SegmentMeta::new(
                uri,
                SegmentKind::Resource,
                NaturalUnit::Line,
                cairn_common::read::BodyFormat::Text,
            ),
        };
        let opened_uri = format!("{}?offset=3", kept[1].1);
        crate::search::opened::mark_opened_results(
            &orch,
            &request("run-2"),
            "run-2",
            &[segment(opened_uri.clone())],
        )
        .await;
        crate::search::opened::mark_opened_results(
            &orch,
            &request("run-1"),
            "run-1",
            &[segment(opened_uri)],
        )
        .await;
        let opened = eventually(
            &db,
            "SELECT rank FROM search_results WHERE opened_at IS NOT NULL",
            |row| row.i64(0),
        )
        .await;
        assert_eq!(opened, vec![2]);

        db.execute_script(
            "INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
               VALUES ('i10', 'pa', 10, 'quill quill quill quill', 4, 4);
             DELETE FROM issues WHERE id = 'i9';",
        )
        .await
        .unwrap();
        index.rebuild(&db).await.unwrap();
        let after = ranks(&read("").await);
        assert_eq!(after.len(), 3);
        let gone_rank = kept
            .iter()
            .position(|(_, uri)| uri == "cairn://p/a/9")
            .unwrap();
        for (index, line) in after.iter().enumerate() {
            if index == gone_rank {
                assert!(line.contains("(gone: no longer indexed)"), "{line}");
                assert!(
                    line.starts_with(&format!("{}. cairn://p/a/9", index + 1)),
                    "{line}"
                );
            } else {
                assert!(line.starts_with(&first[index][..first[index].find(" · ").unwrap()]));
            }
        }
        let fresh = super::super::resource::page(
            &orch,
            &request("run-1"),
            &project_search,
            &params("q=quill"),
        )
        .await
        .unwrap();
        assert!(fresh.body.contains("cairn://p/a/10"), "{}", fresh.body);
        assert!(
            !fresh.body.contains(&format!("cairn://searches/{id} ")),
            "a fresh search is a new id"
        );
    }

    #[tokio::test]
    async fn an_outside_client_neither_lists_nor_reads_a_kept_web_search() {
        let config = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(config.path().join("client.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO search_reads (id, created_at, scope_kind, mode, total_ms, cold, \
               background_in_flight, hits, scope_uri, query, query_key, filters, stored)
             VALUES (1, 1, 'web', 'web', 1, 0, 0, 1, 'cairn://search/web', 'rust async', \
                     'rust async', '', 1),
                    (2, 2, 'workspace', 'lexical', 1, 0, 0, 0, 'cairn://search', \
                     'quill', 'quill', '', 0);
             INSERT INTO search_results (search_id, rank, uri, kind)
             VALUES (1, 1, 'https://example.com/a', 'web');",
        )
        .await
        .unwrap();
        let index = Arc::new(SearchIndex::open_or_create(config.path().join("index")).unwrap());
        let db = Arc::new(db);
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(db.clone(), index)),
            Arc::new(TestServicesBuilder::new().build()),
            config.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        let (_, appearance) = cairn_core_base::run_context::AuthenticatedAgent {
            home: "cairn://p/cairn/t/harness".into(),
            run_id: "r".into(),
            job_id: "j".into(),
        }
        .appearance(1)
        .unwrap();
        let mut client = request("unused");
        client.run_id = None;
        client.origin = Some(cairn_common::protocol::DispatchOrigin::ApiClient(Box::new(
            cairn_common::protocol::ApiClientOrigin {
                client_id: "external".into(),
                label: "External".into(),
                appearance,
            },
        )));
        let mut operator = request("unused");
        operator.run_id = None;

        let listed = |request: McpCallbackRequest| {
            let orch = &orch;
            async move {
                page(orch, &request, &CairnResource::Searches, &[])
                    .await
                    .unwrap()
                    .body
            }
        };
        let for_client = listed(client.clone()).await;
        assert!(!for_client.contains("cairn://searches/1 "), "{for_client}");
        assert!(for_client.contains("cairn://searches/2 "), "{for_client}");
        let for_operator = listed(operator.clone()).await;
        assert!(
            for_operator.contains("cairn://searches/1 "),
            "{for_operator}"
        );

        let web = CairnResource::StoredSearch { id: 1 };
        assert!(page(&orch, &client, &web, &[]).await.is_err());
        let read = page(&orch, &operator, &web, &[]).await.unwrap().body;
        assert!(
            read.contains("1. https://example.com/a · web · external text"),
            "{read}"
        );
    }

    #[tokio::test]
    async fn a_threads_kept_searches_are_listed_and_run_afresh_at_its_address() {
        let config = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(config.path().join("thread.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('pa', 'w', 'A', 'a', '/tmp/a', 1, 1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES ('th', 'pa', 'topic', 1, 1);
             INSERT INTO jobs(id, project_id, status, thread_id, created_at, updated_at)
               VALUES ('job', 'pa', 'running', 'th', 1, 1);
             UPDATE threads SET session_job_id = 'job' WHERE id = 'th';
             INSERT INTO search_reads (id, created_at, scope_kind, mode, total_ms, cold, \
               background_in_flight, hits, job_id, project_id, scope_uri, query, query_key, \
               filters, stored)
             VALUES (1, 1, 'thread', 'lexical', 1, 0, 0, 0, 'job', 'pa', \
                     'cairn://p/a/t/topic/search', 'quill', 'quill', '', 0);",
        )
        .await
        .unwrap();
        let index = Arc::new(SearchIndex::open_or_create(config.path().join("index")).unwrap());
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(Arc::new(db), index)),
            Arc::new(TestServicesBuilder::new().build()),
            config.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        let listed = page(
            &orch,
            &request("run-1"),
            &CairnResource::Searches,
            &params("node=cairn://p/a/t/topic"),
        )
        .await
        .unwrap()
        .body;
        assert!(listed.contains("cairn://searches/1 "), "{listed}");
        let kept = page(
            &orch,
            &request("run-1"),
            &CairnResource::StoredSearch { id: 1 },
            &[],
        )
        .await
        .unwrap()
        .body;
        assert!(
            kept.contains(r#"search {"items":[{"query":"quill","scope":"cairn://p/a/t/topic"}]}"#),
            "{kept}"
        );
    }

    fn git(repo: &std::path::Path, args: &[&str]) -> String {
        let output = std::process::Command::new("git")
            .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
            .args(args)
            .current_dir(repo)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }

    #[tokio::test]
    async fn a_kept_file_search_names_its_commit_once_and_groups_matches_by_file() {
        let config = tempfile::tempdir().unwrap();
        let repo = config.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        let numbered: String = (1..=60).map(|line| format!("  line {line}\n")).collect();
        std::fs::write(repo.join("a.rs"), &numbered).unwrap();
        std::fs::write(repo.join("b.rs"), &numbered).unwrap();
        git(&repo, &["init", "-b", "main", "-q"]);
        git(&repo, &["add", "."]);
        git(&repo, &["commit", "-q", "-m", "one"]);
        let commit = git(&repo, &["rev-parse", "HEAD"]);
        std::fs::write(repo.join("a.rs"), "changed since\n").unwrap();

        let db = LocalDb::open_migrated_for_test(config.path().join("tree.db"))
            .await
            .unwrap();
        db.execute_script(format!(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('pa', 'w', 'A', 'a', '{}', 1, 1);",
            repo.display()
        ))
        .await
        .unwrap();
        let hits: Vec<(&str, usize)> = (0..32)
            .map(|line| ("a.rs", line))
            .chain([("b.rs", 9), ("b.rs", 11), ("b.rs", 39)])
            .collect();
        for (id, old) in [(1, true), (2, false)] {
            db.execute_script(format!(
                "INSERT INTO search_reads (id, created_at, scope_kind, mode, total_ms, cold, \
                   background_in_flight, hits, project_id, scope_uri, query, query_key, filters, \
                   stored, revision)
                 VALUES ({id}, 1, 'files', 'pattern', 1, 0, 0, 35, 'pa', 'file:', 'line', 'line', \
                   '{{\"output_mode\":\"content\",\"pattern\":\"line\"}}', 35, '{commit}');"
            ))
            .await
            .unwrap();
            for (index, (path, line)) in hits.iter().enumerate() {
                let uri = if old {
                    format!("file:{path}?branch={commit}&offset={line}&limit=20")
                } else {
                    format!("file:{path}?offset={line}")
                };
                db.execute(
                    "INSERT INTO search_results (search_id, rank, uri, kind, opened_at) \
                     VALUES (?1, ?2, ?3, 'file', ?4)",
                    vec![
                        Value::Integer(id),
                        Value::Integer(index as i64 + 1),
                        Value::Text(uri),
                        if index == 32 {
                            Value::Integer(5)
                        } else {
                            Value::Null
                        },
                    ],
                )
                .await
                .unwrap();
            }
        }
        let index = Arc::new(SearchIndex::open_or_create(config.path().join("index")).unwrap());
        let mut ports = cairn_core::surface_testing::surface_ports();
        ports.search = Arc::new(crate::SearchHost);
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(Arc::new(db), index)),
            Arc::new(TestServicesBuilder::new().build()),
            config.path().to_path_buf(),
            ports,
        )
        .build();
        let snapshot = orch
            .search()
            .stored_snapshot(&orch, 2)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.project_id, "pa");
        assert_eq!(snapshot.revision, commit);

        let mut operator = request("unused");
        operator.run_id = None;
        let read = |id: i64, query: &'static str| {
            let (orch, operator) = (&orch, &operator);
            async move {
                page(
                    orch,
                    operator,
                    &CairnResource::StoredSearch { id },
                    &params(query),
                )
                .await
            }
        };
        let matches = |body: &str| -> String {
            let start = body.find("\nfile:").unwrap() + 1;
            body[start..body.find("\n\nrun afresh").unwrap()].to_string()
        };

        for id in [1, 2] {
            let first = read(id, "").await.unwrap();
            assert_eq!(
                (first.shown, first.limit, first.total),
                (30, Some(30), Some(35)),
                "an unpaged reader still gets one page"
            );
            assert!(!first.body.contains(&commit), "{}", first.body);
            assert!(
                first
                    .body
                    .contains(&format!("in file: at commit {} · pattern", &commit[..12])),
                "{}",
                first.body
            );
            let listed = matches(&first.body);
            assert_eq!(listed.matches("file:a.rs").count(), 1, "{listed}");
            assert!(listed.starts_with("file:a.rs\n1:  line 1\n2:  line 2\n"));

            let second = read(id, "offset=30").await.unwrap();
            assert_eq!(
                matches(&second.body),
                "file:a.rs\n31:  line 31\n32:  line 32\n\n\
                 file:b.rs · opened\n10:  line 10\n12:  line 12\n40:  line 40"
            );
            let ends = second.unit_ends.unwrap();
            let lines: Vec<&str> = second.body.lines().collect();
            assert_eq!(
                ends.iter().map(|end| lines[end - 1]).collect::<Vec<_>>(),
                [
                    "31:  line 31",
                    "32:  line 32",
                    "10:  line 10",
                    "12:  line 12",
                    "40:  line 40"
                ],
                "each match ends its own unit"
            );

            let around = read(id, "offset=32&around=2").await.unwrap();
            assert_eq!(
                matches(&around.body),
                "file:b.rs · opened\n8-  line 8\n9-  line 9\n10:  line 10\n11-  line 11\n\
                 12:  line 12\n13-  line 13\n14-  line 14\n--\n38-  line 38\n39-  line 39\n\
                 40:  line 40\n41-  line 41\n42-  line 42"
            );
        }
        assert!(read(1, "around=51").await.is_err());
    }

    #[test]
    fn kept_filters_round_trip_through_the_run_afresh_address() {
        let original = vec![
            QueryParam {
                key: "thread".into(),
                value: "50% & more".into(),
            },
            QueryParam {
                key: "kind".into(),
                value: "post,issue".into(),
            },
            QueryParam {
                key: "order".into(),
                value: "oldest".into(),
            },
        ];
        let kept = super::super::resource::canonical_filters(&original, true);
        let reread = params(&kept);
        let value = |key: &str| {
            reread
                .iter()
                .find(|p| p.key == key)
                .map(|p| p.value.clone())
        };
        assert_eq!(value("thread").as_deref(), Some("50% & more"), "{kept}");
        assert_eq!(value("kind").as_deref(), Some("post,issue"), "{kept}");
        assert_eq!(value("order").as_deref(), Some("oldest"), "{kept}");
        assert!(reread.iter().any(|p| p.key == "semantic"), "{kept}");
        let mut asked = vec![QueryParam {
            key: "q".into(),
            value: "\"a b\"".into(),
        }];
        asked.extend(reread);
        let afresh =
            super::super::address::item_for(&cairn_uri::CairnResource::WorkspaceSearch, &asked)
                .unwrap()
                .to_json();
        assert_eq!(afresh["order"], "oldest");
        assert_eq!(afresh["query"], "\"a b\"");
    }

    #[test]
    fn a_kind_the_reader_cannot_search_keeps_its_rank_as_hidden() {
        let row = Row {
            rank: 4,
            uri: "cairn://p/a/t/harness/db/notes/1".to_string(),
            kind: "thread_row".to_string(),
            opened: false,
        };
        let client = SearchGrant {
            excluded_kinds: vec![grant::THREAD_ROW_KIND],
            ..Default::default()
        };
        assert_eq!(
            render_row(&row, None, &client),
            "4. (hidden: not readable by this client)"
        );
        assert!(render_row(&row, None, &SearchGrant::default()).contains("gone"));
    }
}
