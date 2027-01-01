use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use cairn_common::contract::AuthoredSearch;
use cairn_common::query::QueryParam;
use cairn_common::search_call::Tree;
use cairn_db::storage::{
    DocumentAddress, QueryTerms, SearchDocumentMeta, SearchIndex, SearchIndexHit,
};
use cairn_db::turso::Value;
use cairn_uri::{build_project_uri, build_thread_uri, parse_uri, CairnResource, NodeAddress};

use super::grant::{self, SearchGrant};
use super::reads::{self, Mode, SearchRecord, SearchTiming, StoredResult, STORED_DEPTH};
use super::{
    candidate_limit, merge_adjacent_turns, semantic_applies, SemanticLane, RRF_DAMPING,
    SPAN_ACCRUAL, SPAN_TIME_GAP, SPAN_TURN_GAP,
};
use cairn_core::internal::authorization::protected::ProjectReads;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{Excerpt, SearchContentType, SearchFilters, SearchOrder};
use cairn_core_base::resource_support::paging::{record_end, ReadLimits, RecordPage};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_embeddings::turns::{elapsed_ms, Decline, ScoredTurn, SEMANTIC_DEADLINE};

const DEFAULT_HITS: usize = 20;
const MAX_HITS: usize = 100;

pub(super) const FILTER_KEYS: &[&str] = &[
    "kind", "since", "until", "issue", "thread", "role", "in", "authored", "order",
];

const MAX_RANKED_OFFSET: usize = 900;

const RANKED_KEYS: &[&str] = &[
    "q", "kind", "since", "until", "issue", "thread", "role", "in", "authored", "order", "project",
    "offset", "limit", "semantic", "local",
];
const SQL_KEYS: &[&str] = &["sql", "offset", "limit", "project"];

pub(super) fn kinds() -> Vec<&'static str> {
    let mut kinds = Vec::new();
    for content_type in SearchContentType::ALL {
        let kind = content_type.public_kind();
        if !kinds.contains(&kind) {
            kinds.push(kind);
        }
    }
    kinds
}

pub(super) struct Scope {
    pub label: String,
    pub project_ids: Vec<String>,
    pub project: Option<(String, String)>,
    pub thread_id: Option<String>,
    pub issue: Option<(String, i64)>,
}

// WHY: `;` is the byte after `:`, so the range seeks exactly the `db_table:` keys.
const TABLE_KEYS: &str =
    "SELECT key FROM search_documents WHERE key >= 'db_table:' AND key < 'db_table;'";

impl Scope {
    pub(super) fn searched_project(&self) -> Option<&str> {
        self.project.as_ref().map(|(id, _)| id.as_str())
    }

    pub(super) fn kind(&self) -> &'static str {
        if self.thread_id.is_some() {
            "thread"
        } else if self.issue.is_some() {
            "issue"
        } else if self.project.is_some() {
            "project"
        } else {
            "workspace"
        }
    }

    pub(super) fn sql_predicate(&self, alias: &str) -> String {
        if let Some(thread_id) = &self.thread_id {
            let thread = sql_literal(thread_id);
            return format!(
                "{alias}.key IN (SELECT key FROM search_documents WHERE thread_id = {thread} \
                 UNION SELECT key FROM search_document_parties WHERE thread_id = {thread}                  UNION {TABLE_KEYS})"
            );
        }
        if let (Some((_, number)), Some((project_id, _))) = (&self.issue, &self.project) {
            let project = sql_literal(project_id);
            return format!(
                "{alias}.key IN (SELECT key FROM search_documents \
                 WHERE project_id = {project} AND issue = {number} \
                 UNION SELECT key FROM search_document_parties \
                 WHERE project_id = {project} AND issue = {number}                  UNION {TABLE_KEYS})"
            );
        }
        format!(
            "{alias}.project_id IN ({})",
            self.project_ids
                .iter()
                .map(|id| sql_literal(id))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

pub(super) fn sql_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

#[derive(Default)]
#[doc(hidden)]
pub struct Names {
    pub projects: HashMap<String, String>,
    pub threads: HashMap<String, cairn_uri::ThreadHome>,
}

impl Names {
    #[doc(hidden)]
    pub async fn load(db: &LocalDb) -> Result<Self, String> {
        let projects = db
            .query_all("SELECT id, key FROM projects", (), |row| {
                Ok((row.text(0)?, row.text(1)?))
            })
            .await
            .map_err(|error| format!("Failed to read project keys: {error}"))?;
        let threads = db
            .query_all(
                "SELECT t.id, t.name, (SELECT tp.name FROM threads tp WHERE tp.id = t.parent_thread_id) FROM threads t",
                (),
                |row| Ok((row.text(0)?, cairn_db::lineage::thread_home(row.text(1)?, row.opt_text(2)?))),
            )
            .await
            .map_err(|error| format!("Failed to read thread names: {error}"))?;
        Ok(Self {
            projects: projects.into_iter().collect(),
            threads: threads.into_iter().collect(),
        })
    }

    #[doc(hidden)]
    pub fn uri(
        &self,
        row: &SearchDocumentMeta,
        authored: Option<AuthoredSearch>,
    ) -> Option<String> {
        let tail = if authored.is_some() {
            row.authored_uri_tail.as_deref().unwrap_or(&row.uri_tail)
        } else {
            &row.uri_tail
        };
        match row.uri_base.as_str() {
            "absolute" => Some(tail.to_string()),
            "thread" => {
                let project = self.projects.get(&row.project_id)?;
                let thread = self.threads.get(row.thread_id.as_ref()?)?;
                Some(format!("{}{}", build_thread_uri(project, thread), tail))
            }
            _ => {
                let project = self.projects.get(&row.project_id)?;
                Some(format!("{}{}", build_project_uri(project), tail))
            }
        }
    }
}

pub async fn page(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    params: &[QueryParam],
) -> Result<RecordPage, String> {
    let place = match resource {
        CairnResource::SearchWeb => super::SearchPlace::Web,
        CairnResource::WorkspaceSearch => super::SearchPlace::Workspace,
        CairnResource::ProjectSearch { .. } => super::SearchPlace::Project(resource),
        CairnResource::JobSearch { .. } => super::SearchPlace::Here(resource),
        _ => return Err("Not a search resource".into()),
    };
    super::run(orch, request, place, params)
        .await
        .map(|answer| answer.page)
}

pub(super) async fn local_page(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    params: &[QueryParam],
    files: Option<(&Tree, &str)>,
) -> Result<super::Answer, String> {
    let mut timing = SearchTiming::starting_at(Instant::now());
    let address = resource.to_uri();
    let workspace = matches!(resource, CairnResource::WorkspaceSearch);
    let (query, sql) = (param(params, "q"), param(params, "sql"));
    let allowed = match (query, sql) {
        (Some(_), Some(_)) => {
            return Err(format!(
                "{address} takes q= (ranked full-text) or sql= (read-only SQL), not both"
            ))
        }
        (None, None) => {
            return Err(format!(
                "{address} needs sql=SELECT ... (read-only, over documents, thread_rows and \
                 hits()); to find something by words, call search with `query`"
            ))
        }
        (Some(_), None) => RANKED_KEYS,
        (None, Some(_)) => SQL_KEYS,
    };
    if let Some(unsupported) = params
        .iter()
        .find(|p| !allowed.contains(&p.key.as_str()) || (p.key == "project" && !workspace))
    {
        let mode = if query.is_some() { "q=" } else { "sql=" };
        let hint = match unsupported.key.as_str() {
            "search" => "; the query rides in q=".to_string(),
            "project" => {
                format!("; project= narrows cairn://search, and {address} is already one project's")
            }
            "authored" => "; use hits('query', 'authored=operator') within sql=".to_string(),
            _ => String::new(),
        };
        let keys: Vec<&str> = allowed
            .iter()
            .copied()
            .filter(|key| workspace || *key != "project")
            .collect();
        return Err(format!(
            "'{}' is not a key of {address} with {mode}; it takes {}{hint}",
            unsupported.key,
            keys.join(", ")
        ));
    }

    let scope = resolve_scope(orch, resource, params).await?;
    let limits = ReadLimits::for_request(request);
    let scope_started = Instant::now();
    let grant = grant::for_caller(request);
    let grant = if sql.is_some() || can_return_files(params) {
        grant.with_file_scope(orch, request).await
    } else {
        grant.with_run_project(orch, request).await
    };
    timing.scope_ms = Some(elapsed_ms(scope_started));
    match (query, sql) {
        (_, Some(sql)) => {
            super::sql::run(orch, request, &scope, &grant, sql, params, timing.started())
                .await
                .map(|page| super::Answer { page, kept: None })
        }
        (Some(query), None) => {
            let scope_uri = match param(params, "project") {
                Some(key) if workspace => format!("{address}?project={}", key.trim()),
                _ => address.clone(),
            };
            ranked(
                orch, request, &scope, &scope_uri, &grant, query, params, limits, timing, files,
            )
            .await
        }
        (None, None) => unreachable!("refused above"),
    }
}

fn can_return_files(params: &[QueryParam]) -> bool {
    let mut kinds = params.iter().filter(|p| p.key == "kind").peekable();
    if kinds.peek().is_none() {
        return param(params, "authored").is_none();
    }
    kinds.any(|p| {
        p.value
            .split(',')
            .any(|kind| kind.trim() == grant::FILE_KIND)
    })
}

fn param<'a>(params: &'a [QueryParam], key: &str) -> Option<&'a str> {
    params
        .iter()
        .find(|p| p.key == key)
        .map(|p| p.value.as_str())
}

pub(super) fn parse_offset(
    params: &[QueryParam],
    max: Option<usize>,
    why: &str,
) -> Result<usize, String> {
    let Some(raw) = param(params, "offset") else {
        return Ok(0);
    };
    match (raw.trim().parse::<usize>(), max) {
        (Ok(offset), None) => Ok(offset),
        (Ok(offset), Some(max)) if offset <= max => Ok(offset),
        (_, Some(max)) => Err(format!(
            "offset must be a whole number from 0 to {max}: {why}"
        )),
        (Err(_), None) => Err("offset must be a whole number".to_string()),
    }
}

pub(super) fn parse_limit(
    params: &[QueryParam],
    limits: ReadLimits,
    default: usize,
    max: usize,
) -> Result<Option<usize>, String> {
    let Some(raw) = param(params, "limit") else {
        return Ok(match limits {
            ReadLimits::Paged => Some(default),
            ReadLimits::Whole => None,
        });
    };
    let ceiling = match limits {
        ReadLimits::Paged => max,
        ReadLimits::Whole => usize::MAX,
    };
    match raw.trim().parse::<usize>() {
        Ok(limit) if (1..=ceiling).contains(&limit) => Ok(Some(limit)),
        _ => Err(match limits {
            ReadLimits::Paged => format!("limit must be a whole number from 1 to {max}"),
            ReadLimits::Whole => "limit must be a positive whole number".to_string(),
        }),
    }
}

pub(super) async fn project_by_key(db: &LocalDb, key: &str) -> Result<(String, String), String> {
    let canonical = cairn_uri::canonical_project(key);
    let row = db
        .read(move |conn| {
            let canonical = canonical.clone();
            Box::pin(async move {
                let row = cairn_db::storage::address_lookup::PROJECT_BY_KEY
                    .fetch_one(conn, (canonical.as_str(),))
                    .await?;
                row.map(|row| {
                    Ok::<_, cairn_core_base::storage::DbError>((row.text(0)?, row.text(1)?))
                })
                .transpose()
            })
        })
        .await
        .map_err(|error| format!("Failed to resolve project '{key}': {error}"))?;
    row.ok_or_else(|| format!("Project '{key}' not found"))
}

async fn thread_by_home(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    home: &cairn_uri::ThreadHome,
) -> Result<String, String> {
    let name = home.path();
    cairn_core_base::threads::address::thread_id_in_project(db, project_id, home)
        .await
        .map_err(|error| format!("Failed to resolve thread '{name}': {error}"))?
        .ok_or_else(|| format!("Thread '{name}' not found in project {project_key}"))
}

async fn issue_by_number(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    number: i64,
) -> Result<String, String> {
    let rows = db
        .query_all(
            "SELECT id FROM issues WHERE project_id = ?1 AND number = ?2 LIMIT 1",
            vec![Value::Text(project_id.to_string()), Value::Integer(number)],
            |row| row.text(0),
        )
        .await
        .map_err(|error| format!("Failed to resolve issue {project_key}/{number}: {error}"))?;
    rows.into_iter()
        .next()
        .ok_or_else(|| format!("Issue {project_key}/{number} not found"))
}

async fn resolve_scope(
    orch: &Orchestrator,
    resource: &CairnResource,
    params: &[QueryParam],
) -> Result<Scope, String> {
    let db = &orch.db.local;
    match resource {
        CairnResource::ProjectSearch { project } => {
            let (id, key) = project_by_key(db, project).await?;
            Ok(Scope {
                label: format!("project {key}"),
                project_ids: vec![id.clone(), String::new()],
                project: Some((id, key)),
                thread_id: None,
                issue: None,
            })
        }
        CairnResource::WorkspaceSearch => match param(params, "project") {
            Some(key) => {
                let (id, key) = project_by_key(db, key.trim()).await?;
                Ok(Scope {
                    label: format!("project {key}"),
                    project_ids: vec![id.clone(), String::new()],
                    project: Some((id, key)),
                    thread_id: None,
                    issue: None,
                })
            }
            None => {
                let mut project_ids = cairn_core_base::navigation::project_authority(db)
                    .await
                    .map_err(|error| format!("Failed to list projects: {error}"))?;
                project_ids.push(String::new());
                Ok(Scope {
                    label: "the workspace".to_string(),
                    project_ids,
                    project: None,
                    thread_id: None,
                    issue: None,
                })
            }
        },
        CairnResource::JobSearch {
            project,
            number,
            exec_seq,
            node_id,
            ..
        } => {
            let (id, key) = project_by_key(db, project).await?;
            match NodeAddress::new(*number, *exec_seq, node_id) {
                NodeAddress::Thread { home } => {
                    let name = home.path();
                    let thread_id = thread_by_home(db, &id, &key, &home).await?;
                    Ok(Scope {
                        label: format!("thread {key}/{name}"),
                        project_ids: vec![id.clone(), String::new()],
                        project: Some((id, key)),
                        thread_id: Some(thread_id),
                        issue: None,
                    })
                }
                NodeAddress::Node { number, .. } => {
                    let number = i64::from(number);
                    let issue_id = issue_by_number(db, &id, &key, number).await?;
                    Ok(Scope {
                        label: format!("issue {key}/{number}"),
                        project_ids: vec![id.clone(), String::new()],
                        project: Some((id, key)),
                        thread_id: None,
                        issue: Some((issue_id, number)),
                    })
                }
            }
        }
        other => Err(format!("{} is not a search resource", other.to_uri())),
    }
}

#[derive(Debug, Default)]
pub(super) struct FilterArgs {
    kinds: Option<Vec<String>>,
    since: Option<i64>,
    until: Option<i64>,
    issue: Option<String>,
    thread: Option<String>,
    role: Option<String>,
    title_only: bool,
    authored: Option<AuthoredSearch>,
    order: SearchOrder,
}

impl FilterArgs {
    pub(super) fn parse<'a>(
        pairs: impl IntoIterator<Item = (&'a str, &'a str)>,
        context: &str,
    ) -> Result<Self, String> {
        Self::parse_with_clock(cairn_core::internal::clock::host(), pairs, context)
    }

    fn parse_with_clock<'a>(
        clock: &cairn_core::internal::clock::HostClock,
        pairs: impl IntoIterator<Item = (&'a str, &'a str)>,
        context: &str,
    ) -> Result<Self, String> {
        let mut args = Self::default();
        for (key, value) in pairs {
            let value = value.trim();
            match key {
                "kind" => {
                    let kinds: Vec<String> = value
                        .split(',')
                        .map(str::trim)
                        .filter(|kind| !kind.is_empty())
                        .map(str::to_string)
                        .collect();
                    let known = super::resource::kinds();
                    if let Some(unknown) = kinds.iter().find(|kind| !known.contains(&kind.as_str()))
                    {
                        return Err(format!(
                            "Unknown kind '{unknown}' in {context}; kinds are {}",
                            known.join(", ")
                        ));
                    }
                    args.kinds = Some(kinds);
                }
                "since" => {
                    args.since = Some(cairn_core::internal::clock::parse_time_bound(
                        clock, "since", value, false,
                    )?)
                }
                "until" => {
                    args.until = Some(cairn_core::internal::clock::parse_time_bound(
                        clock, "until", value, true,
                    )?)
                }
                "issue" => args.issue = Some(value.to_string()),
                "thread" => args.thread = Some(value.to_string()),
                "role" => args.role = Some(value.to_string()),
                "authored" => match value {
                    "operator" => args.authored = Some(AuthoredSearch::Operator),
                    _ => {
                        return Err(format!(
                            "Unsupported authored='{value}' in {context}; use authored=operator"
                        ))
                    }
                },
                "order" => {
                    args.order = value
                        .parse()
                        .map_err(|error| format!("{error} in {context}"))?
                }
                "in" => match value {
                    "title" => args.title_only = true,
                    other => {
                        return Err(format!(
                            "Unsupported in='{other}' in {context}; the one axis is in=title"
                        ))
                    }
                },
                other => {
                    return Err(format!(
                        "'{other}' is not a filter in {context}; filters are {}",
                        FILTER_KEYS.join(", ")
                    ))
                }
            }
        }
        if args.authored.is_some() && args.title_only {
            return Err(format!(
                "authored=operator cannot be combined with in=title in {context}"
            ));
        }
        let undated = outside_kind_names();
        if args.order.is_dated()
            && args.kinds.as_ref().is_some_and(|kinds| {
                !kinds.is_empty() && kinds.iter().all(|kind| undated.contains(&kind.as_str()))
            })
        {
            return Err(format!(
                "order by date needs dated documents, and {} have no date; drop `order`, or name \
                 another kind",
                undated.join(", ")
            ));
        }
        Ok(args)
    }

    pub(super) fn names_thread_rows(&self) -> bool {
        self.kinds
            .as_ref()
            .is_some_and(|kinds| kinds.iter().any(|kind| kind == grant::THREAD_ROW_KIND))
    }
}

pub(super) async fn index_filters(
    db: &LocalDb,
    scope: &Scope,
    args: &FilterArgs,
    grant: &SearchGrant,
) -> Result<SearchFilters, String> {
    if args.names_thread_rows() && grant.excludes(grant::THREAD_ROW_KIND) {
        return Err(grant::THREAD_ROWS_REFUSAL.to_string());
    }
    let content_types = args.kinds.as_ref().map(|kinds| {
        kinds
            .iter()
            .flat_map(|kind| SearchContentType::from_public_kinds(kind))
            .map(|content_type| content_type.to_string())
            .collect::<Vec<_>>()
    });

    let mut issue_id = scope.issue.as_ref().map(|(id, _)| id.clone());
    if let Some(raw) = &args.issue {
        if scope.issue.is_some() {
            return Err(format!("This search is already scoped to {}", scope.label));
        }
        issue_id = Some(resolve_issue_ref(db, scope, raw).await?);
    }
    let mut thread_id = scope.thread_id.clone();
    if let Some(raw) = &args.thread {
        if scope.thread_id.is_some() {
            return Err(format!("This search is already scoped to {}", scope.label));
        }
        thread_id = Some(resolve_thread_ref(db, scope, raw).await?);
    }

    Ok(SearchFilters {
        project_id: None,
        issue_id,
        thread_id,
        content_types,
        role: args.role.clone(),
        title_only: args.title_only,
        authored: args.authored,
        since: args.since,
        until: args.until,
        exclude_content_types: grant.excluded_content_types(),
        exclude_keys: grant.refused_file_keys(),
        exclude_key_prefixes: grant.refused_file_key_prefixes(),
        file_project: grant.file_project().map(str::to_string),
        library_project: Some(grant.library_scope(scope.searched_project())),
        tables_beside_scope: (scope.issue.is_some() || scope.thread_id.is_some())
            && args.issue.is_none()
            && args.thread.is_none(),
        order: args.order,
        limit: None,
    })
}

async fn resolve_issue_ref(db: &LocalDb, scope: &Scope, raw: &str) -> Result<String, String> {
    if raw.starts_with("cairn:") {
        let Some(CairnResource::Issue { project, number }) = parse_uri(raw) else {
            return Err(format!(
                "issue='{raw}' is not an issue URI (cairn://p/PROJECT/NUMBER)"
            ));
        };
        let (id, key) = project_by_key(db, &project).await?;
        return issue_by_number(db, &id, &key, i64::from(number)).await;
    }
    let number = raw
        .parse::<i64>()
        .map_err(|_| format!("issue='{raw}' is neither an issue number nor an issue URI"))?;
    let Some((project_id, key)) = &scope.project else {
        return Err(format!(
            "issue={raw} needs one project in scope; give the issue's URI (cairn://p/PROJECT/{number})"
        ));
    };
    issue_by_number(db, project_id, key, number).await
}

async fn resolve_thread_ref(db: &LocalDb, scope: &Scope, raw: &str) -> Result<String, String> {
    if raw.starts_with("cairn:") {
        let Some((project, home)) = parse_uri(raw).as_ref().and_then(cairn_uri::thread_root) else {
            return Err(format!(
                "thread='{raw}' is not a thread URI (cairn://p/PROJECT/t/NAME)"
            ));
        };
        let (id, key) = project_by_key(db, &project).await?;
        return thread_by_home(db, &id, &key, &home).await;
    }
    let Some((project_id, key)) = &scope.project else {
        return Err(format!(
            "thread={raw} needs one project in scope; give the thread's URI (cairn://p/PROJECT/t/{raw})"
        ));
    };
    thread_by_home(db, project_id, key, &cairn_uri::ThreadHome::top(raw)).await
}

#[derive(Clone)]
pub(super) struct Place {
    uri: String,
    kind: String,
    created_at: i64,
    role: String,
    turns: Option<(i64, i64)>,
    span_time: Option<(i64, i64)>,
    matches: usize,
    title: String,
    snippet: Excerpt,
    rank: f64,
    matched: u64,
    earlier_version: Option<i64>,
    job_id: Option<String>,
    changed_on_branch: bool,
    issue_id: Option<String>,
    keys: Vec<String>,
    position: usize,
}

struct Member<'a> {
    position: usize,
    hit: SearchIndexHit,
    row: &'a SearchDocumentMeta,
    uri: String,
}

impl Place {
    fn of(member: &Member<'_>) -> Self {
        Self {
            uri: member.uri.clone(),
            kind: member.row.kind.clone(),
            created_at: member.hit.created_at,
            role: member.row.role.clone(),
            turns: None,
            span_time: None,
            matches: 1,
            title: member.row.title.clone(),
            snippet: member.hit.snippet.clone(),
            rank: member.hit.rank,
            matched: member.hit.matched,
            earlier_version: None,
            job_id: member.row.job_id.clone(),
            changed_on_branch: false,
            issue_id: (member.hit.content_type == SearchContentType::Issue)
                .then(|| member.hit.id.clone()),
            keys: vec![member.hit.key.clone()],
            position: member.position,
        }
    }

    fn versions(
        members: &[&Member<'_>],
        newest: Option<i64>,
        tiers: Tiers,
        order: SearchOrder,
    ) -> Option<Self> {
        let best = if order.is_dated() {
            members.iter().min_by_key(|member| member.position)
        } else {
            members.iter().max_by(|a, b| {
                tiers
                    .held(a.hit.matched)
                    .cmp(&tiers.held(b.hit.matched))
                    .then(a.hit.rank.total_cmp(&b.hit.rank))
            })
        }?;
        let mut place = Self::of(best);
        place.matches = members.len();
        let newest = newest
            .into_iter()
            .chain(members.iter().map(|member| member.hit.created_at))
            .max();
        (place.created_at, place.earlier_version) = version_time(best.hit.created_at, newest);
        Some(place)
    }

    fn span(members: &[&Member<'_>], order: SearchOrder) -> Option<Self> {
        let peak = members
            .iter()
            .max_by(|a, b| a.hit.rank.total_cmp(&b.hit.rank))?;
        let accrued: f64 =
            members.iter().map(|member| member.hit.rank).sum::<f64>() - peak.hit.rank;
        let turns: Vec<i64> = members
            .iter()
            .filter_map(|member| member.row.turn)
            .collect();
        let lead = if order.is_dated() {
            members.iter().min_by_key(|member| member.position)?
        } else {
            peak
        };
        let mut place = Self::of(lead);
        place.matches = members.len();
        place.keys = members
            .iter()
            .map(|member| member.hit.key.clone())
            .collect();
        place.rank = peak.hit.rank + SPAN_ACCRUAL * accrued;
        place.matched = members
            .iter()
            .fold(0, |matched, member| matched | member.hit.matched);
        if turns.len() == members.len() {
            place.turns = turns.iter().min().copied().zip(turns.iter().max().copied());
        } else {
            let times = members.iter().map(|member| member.hit.created_at);
            place.span_time = times.clone().min().zip(times.max());
        }
        Some(place)
    }
}

fn stretches<'m, 'a>(members: &'m [Member<'a>]) -> Vec<Vec<&'m Member<'a>>> {
    let mut out: Vec<Vec<&Member<'a>>> = Vec::new();
    for member in members {
        match out.last_mut() {
            Some(stretch)
                if stretch.last().is_some_and(|last| {
                    member.hit.created_at - last.hit.created_at <= SPAN_TIME_GAP
                }) =>
            {
                stretch.push(member)
            }
            _ => out.push(vec![member]),
        }
    }
    out
}

#[doc(hidden)]
pub struct Lexical {
    places: Vec<Place>,
    terms: QueryTerms,
    complete: bool,
}

#[cfg(test)]
impl Place {
    pub(super) fn uri(&self) -> &str {
        &self.uri
    }

    pub(super) fn kind(&self) -> &str {
        &self.kind
    }

    pub(super) fn created_at(&self) -> i64 {
        self.created_at
    }

    pub(super) fn matched(&self) -> u64 {
        self.matched
    }

    pub(super) fn keys(&self) -> &[String] {
        &self.keys
    }
}

impl Lexical {
    #[doc(hidden)]
    pub fn uris(&self) -> impl Iterator<Item = &str> {
        self.places.iter().map(|place| place.uri.as_str())
    }
}

#[cfg(test)]
impl Lexical {
    pub(super) fn into_parts(self) -> (Vec<Place>, QueryTerms) {
        (self.places, self.terms)
    }

    pub(super) fn dated(&self) -> impl Iterator<Item = (&str, i64)> {
        self.places
            .iter()
            .map(|place| (place.uri.as_str(), place.created_at))
    }

    pub(super) fn terms(&self) -> &QueryTerms {
        &self.terms
    }

    pub(super) fn complete(&self) -> bool {
        self.complete
    }

    pub(super) fn rule(&self) -> Option<String> {
        matching_rule(&self.terms, &self.places, SearchOrder::Relevance)
    }
}

impl Lexical {
    fn yielding(mut self, mixed: bool) -> Self {
        if mixed {
            self.places = yield_tables(self.places, TABLE_YIELD);
        }
        self
    }
}

pub(super) const TABLE_YIELD: usize = 1;

pub(super) fn yield_tables(places: Vec<Place>, by: usize) -> Vec<Place> {
    let mut placed: Vec<(usize, Place)> = places.into_iter().enumerate().collect();
    placed.sort_by_key(|(position, place)| {
        let table = place.kind == grant::DB_TABLE_KIND;
        (position + if table { by } else { 0 }, table)
    });
    placed.into_iter().map(|(_, place)| place).collect()
}

fn mixes_tables(filters: &SearchFilters) -> bool {
    filters.content_types.as_ref().is_some_and(|types| {
        types.len() > 1 && types.iter().any(|kind| kind == grant::DB_TABLE_KIND)
    })
}

#[doc(hidden)]
pub async fn lexical(
    index: &SearchIndex,
    names: &Names,
    query: &str,
    filters: SearchFilters,
    project_ids: &[String],
) -> Result<Lexical, String> {
    let mixed = mixes_tables(&filters);
    let found = lexical_as_scored(index, names, query, filters, project_ids).await?;
    Ok(found.yielding(mixed))
}

const REFUSAL_PASSES: usize = 8;

// WHY: every counted file is checked on disk, so a total is exact only up to here.
const COUNTED_MATCHES: usize = 500;

#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Counted {
    Exactly(usize),
    AtLeast(usize),
}

impl Counted {
    fn less(self, refused: usize) -> Self {
        match self {
            Self::Exactly(count) => Self::Exactly(count.saturating_sub(refused)),
            Self::AtLeast(count) => Self::AtLeast(count.saturating_sub(refused)),
        }
    }
}

impl std::fmt::Display for Counted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Exactly(count) => write!(f, "{count}"),
            Self::AtLeast(count) => write!(f, "at least {count}"),
        }
    }
}

#[doc(hidden)]
pub struct Readable<'a> {
    grant: &'a SearchGrant,
    config_dir: &'a std::path::Path,
    deny: &'a [std::path::PathBuf],
    outbox: &'a LocalDb,
    reads: tokio::sync::OnceCell<Arc<ProjectReads>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Completeness {
    Told,
    Unasked,
}

impl<'a> Readable<'a> {
    #[doc(hidden)]
    pub fn new(
        grant: &'a SearchGrant,
        config_dir: &'a std::path::Path,
        deny: &'a [std::path::PathBuf],
        outbox: &'a LocalDb,
    ) -> Self {
        Self {
            grant,
            config_dir,
            deny,
            outbox,
            reads: tokio::sync::OnceCell::new(),
        }
    }

    #[doc(hidden)]
    pub async fn lexical(
        &self,
        index: &Arc<SearchIndex>,
        names: &Names,
        query: &str,
        filters: &mut SearchFilters,
        project_ids: &[String],
    ) -> Result<Lexical, String> {
        self.ranked(
            index,
            names,
            query,
            filters,
            project_ids,
            Completeness::Told,
        )
        .await
    }

    // WHY: the index can hold a path from before it became a link to a credential, and only the
    // checkout says so. Excluding it and asking again keeps it out of the ranking and the page,
    // not just out of the hits shown.
    async fn ranked(
        &self,
        index: &Arc<SearchIndex>,
        names: &Names,
        query: &str,
        filters: &mut SearchFilters,
        project_ids: &[String],
        completeness: Completeness,
    ) -> Result<Lexical, String> {
        let pass = move |filters: SearchFilters| async move {
            let mixed = mixes_tables(&filters);
            let authored = filters.authored;
            let (reader, query, projects) =
                (index.clone(), query.to_string(), project_ids.to_vec());
            let matched = super::off_task(move || {
                match_lexical(&reader, &query, filters, &projects, completeness)
            })
            .await??;
            Ok::<_, String>(
                matched
                    .placed(index, names, authored)
                    .await?
                    .yielding(mixed),
            )
        };
        let mut found = pass(filters.clone()).await?;
        for _ in 0..REFUSAL_PASSES {
            let refused = self.refused_keys(&found.places).await;
            if refused.is_empty() {
                return Ok(found);
            }
            filters.exclude_keys.extend(refused);
            found = pass(filters.clone()).await?;
        }
        let refused = self.refused_keys(&found.places).await;
        if !refused.is_empty() {
            let files = self.grant.files.as_ref();
            found.places.retain(|place| {
                files
                    .and_then(|files| file_place_key(place, files))
                    .is_none_or(|key| !refused.contains(&key))
            });
            found.complete = false;
        }
        Ok(found)
    }

    #[doc(hidden)]
    pub async fn count(
        &self,
        index: &Arc<SearchIndex>,
        query: &str,
        filters: &SearchFilters,
        project_ids: &[String],
        most: usize,
    ) -> Result<Counted, String> {
        let (index, query, filters, projects) = (
            index.clone(),
            query.to_string(),
            filters.clone(),
            project_ids.to_vec(),
        );
        let found = super::off_task(move || {
            index.search_keys(&query, &filters, Some(&projects), Some(most))
        })
        .await?
        .map_err(|error| format!("Search failed: {error}"))?;
        let every = found.matched <= most;
        let keys = found.hits.into_iter().map(|(key, _)| key).collect();
        let readable = self.drop_refused(keys).await.len();
        Ok(if every {
            Counted::Exactly(readable)
        } else {
            Counted::AtLeast(readable)
        })
    }

    async fn refused_keys(&self, places: &[Place]) -> std::collections::HashSet<String> {
        let Some(files) = &self.grant.files else {
            return Default::default();
        };
        let held: std::collections::HashSet<String> = places
            .iter()
            .filter_map(|place| file_place_key(place, files))
            .collect();
        let allowed = self.drop_refused(held.clone()).await;
        held.difference(&allowed).cloned().collect()
    }

    async fn drop_refused(
        &self,
        keys: std::collections::HashSet<String>,
    ) -> std::collections::HashSet<String> {
        self.grant
            .drop_refused(&self.reads, self.config_dir, self.deny, self.outbox, keys)
            .await
    }

    async fn check_output(
        &self,
        places: &mut Vec<Place>,
        section: Option<OutsideSection>,
    ) -> Option<OutsideSection> {
        self.check_file_places(places).await;
        let mut section = section?;
        let found = section.places.len();
        self.check_file_places(&mut section.places).await;
        section.total = section.total.less(found - section.places.len());
        section.places.truncate(SECTION_LENGTH);
        (!section.places.is_empty()).then_some(section)
    }

    async fn check_file_places(&self, places: &mut Vec<Place>) {
        let Some(files) = &self.grant.files else {
            places.retain(|place| place.kind != grant::FILE_KIND);
            return;
        };
        let held = places
            .iter()
            .filter_map(|place| file_place_key(place, files))
            .collect();
        let allowed = self.drop_refused(held).await;
        places.retain_mut(|place| {
            if place.kind != grant::FILE_KIND {
                return true;
            }
            if !file_place_key(place, files).is_some_and(|key| allowed.contains(&key)) {
                return false;
            }
            place.changed_on_branch =
                file_hit_path(&place.uri).is_some_and(|path| files.changed.contains(path));
            true
        });
    }
}

fn file_place_key(place: &Place, files: &grant::FileScope) -> Option<String> {
    (place.kind == grant::FILE_KIND)
        .then(|| file_hit_path(&place.uri))
        .flatten()
        .map(|path| format!("{}:{}:{path}", grant::FILE_KIND, files.project_id))
}

pub(super) async fn lexical_as_scored(
    index: &SearchIndex,
    names: &Names,
    query: &str,
    filters: SearchFilters,
    project_ids: &[String],
) -> Result<Lexical, String> {
    let authored = filters.authored;
    match_lexical(index, query, filters, project_ids, Completeness::Told)?
        .placed(index, names, authored)
        .await
}

struct Matched {
    hits: Vec<SearchIndexHit>,
    terms: QueryTerms,
    complete: bool,
    order: SearchOrder,
}

impl Matched {
    async fn placed(
        self,
        index: &SearchIndex,
        names: &Names,
        authored: Option<AuthoredSearch>,
    ) -> Result<Lexical, String> {
        let places =
            lexical_places(index, names, self.hits, &self.terms, authored, self.order).await?;
        Ok(Lexical {
            places,
            terms: self.terms,
            complete: self.complete,
        })
    }
}

fn match_lexical(
    index: &SearchIndex,
    query: &str,
    filters: SearchFilters,
    project_ids: &[String],
    completeness: Completeness,
) -> Result<Matched, String> {
    let terms = index
        .query_terms_for_filters(query, &filters)
        .map_err(|error| format!("Search failed: {error}"))?;
    let complete = match filters.limit {
        Some(_) if completeness == Completeness::Unasked => false,
        Some(depth) => {
            index
                .search_keys(query, &filters, Some(project_ids), Some(1))
                .map_err(|error| format!("Search failed: {error}"))?
                .matched
                <= depth
        }
        None => true,
    };
    let order = filters.order;
    let hits = index
        .search_in_projects(query, Some(filters), project_ids)
        .map_err(|error| format!("Search failed: {error}"))?;
    Ok(Matched {
        hits,
        terms,
        complete,
        order,
    })
}

async fn lexical_places(
    index: &SearchIndex,
    names: &Names,
    hits: Vec<SearchIndexHit>,
    terms: &QueryTerms,
    authored: Option<AuthoredSearch>,
    order: SearchOrder,
) -> Result<Vec<Place>, String> {
    let keys: Vec<String> = hits.iter().map(|hit| hit.key.clone()).collect();
    let rows = index
        .document_metadata(&keys)
        .await
        .map_err(|error| format!("Search metadata lookup failed: {error}"))?;
    let artifacts: Vec<DocumentAddress> = rows
        .values()
        .filter(|row| row.kind == "artifact")
        .map(DocumentAddress::of)
        .collect();
    let newest_versions = index
        .newest_artifact_versions(&artifacts)
        .await
        .map_err(|error| format!("Search metadata lookup failed: {error}"))?;
    Ok(places(
        hits,
        &rows,
        names,
        Tiers::of(terms),
        &newest_versions,
        authored,
        order,
    ))
}

#[derive(Debug, Clone, Copy, Default)]
struct Tiers {
    exact: u64,
    counted: u64,
}

impl Tiers {
    fn of(terms: &QueryTerms) -> Self {
        Self {
            exact: terms.exact_mask(),
            counted: terms.counted_mask(),
        }
    }

    fn held(self, matched: u64) -> (u32, u32) {
        (
            (matched & self.exact).count_ones(),
            (matched & self.counted).count_ones(),
        )
    }
}

fn matching_rule(terms: &QueryTerms, places: &[Place], order: SearchOrder) -> Option<String> {
    let counted = terms.counted_mask();
    let mut parts = Vec::new();
    match order {
        SearchOrder::Relevance => {}
        SearchOrder::Oldest => parts.push("oldest first".to_string()),
        SearchOrder::Newest => parts.push("newest first".to_string()),
    }
    if counted.count_ones() > 1 && !order.is_dated() {
        let words = terms.counted().join(", ");
        parts.push(
            if places
                .iter()
                .any(|place| place.matched & counted == counted)
            {
                format!("all of {words} first")
            } else {
                format!("no document has all of {words}; most first")
            },
        );
    }
    let dead = terms.dead();
    if !dead.is_empty() {
        parts.push(format!("no document contains: {}", dead.join(", ")));
    }
    (!parts.is_empty()).then(|| format!("Ranked: {}.", parts.join("; ")))
}

fn version_time(matched: i64, newest: Option<i64>) -> (i64, Option<i64>) {
    let current = newest.map_or(matched, |newest| newest.max(matched));
    (current, (matched < current).then_some(matched))
}

fn places(
    hits: Vec<SearchIndexHit>,
    rows: &HashMap<String, SearchDocumentMeta>,
    names: &Names,
    tiers: Tiers,
    newest_versions: &HashMap<DocumentAddress, i64>,
    authored: Option<AuthoredSearch>,
    order: SearchOrder,
) -> Vec<Place> {
    let mut out = gathered(hits, rows, names, newest_versions, authored, tiers, order);
    // WHY: dated hits arrive in the index's one total order. Any other tie-break here would move
    // places between pages that read to different depths.
    if order.is_dated() {
        out.sort_by_key(|place| place.position);
        return out;
    }
    out.sort_by(|a, b| {
        coverage_first(
            (tiers.held(a.matched), a.rank, a.created_at),
            (tiers.held(b.matched), b.rank, b.created_at),
        )
        .then(a.uri.cmp(&b.uri))
    });
    out
}

fn gathered(
    hits: Vec<SearchIndexHit>,
    rows: &HashMap<String, SearchDocumentMeta>,
    names: &Names,
    newest_versions: &HashMap<DocumentAddress, i64>,
    authored: Option<AuthoredSearch>,
    tiers: Tiers,
    order: SearchOrder,
) -> Vec<Place> {
    let mut out = Vec::new();
    let mut conversations: HashMap<String, Vec<Member<'_>>> = HashMap::new();
    let mut artifacts: HashMap<String, Vec<Member<'_>>> = HashMap::new();
    for (position, hit) in hits.into_iter().enumerate() {
        let Some(row) = rows.get(&hit.key) else {
            continue;
        };
        let Some(uri) = names.uri(row, authored) else {
            continue;
        };
        let member = Member {
            position,
            hit,
            row,
            uri,
        };
        if row.kind == "artifact" {
            artifacts
                .entry(member.uri.clone())
                .or_default()
                .push(member);
        } else if row.kind == "chat_turn" {
            let conversation = match (&row.job_id, row.turn) {
                (Some(job_id), Some(_)) => format!("job:{job_id}"),
                _ => format!("uri:{}", member.uri),
            };
            conversations.entry(conversation).or_default().push(member);
        } else {
            out.push(Place::of(&member));
        }
    }
    for members in artifacts.into_values() {
        let newest = members.first().and_then(|member| {
            newest_versions
                .get(&DocumentAddress::of(member.row))
                .copied()
        });
        out.extend(Place::versions(
            &members.iter().collect::<Vec<_>>(),
            newest,
            tiers,
            order,
        ));
    }
    for (conversation, mut members) in conversations {
        if conversation.starts_with("uri:") {
            members.sort_by_key(|member| member.hit.created_at);
            out.extend(
                stretches(&members)
                    .iter()
                    .filter_map(|stretch| Place::span(stretch, order)),
            );
            continue;
        }
        members.sort_by_key(|member| member.row.turn.unwrap_or_default());
        let turns: Vec<(usize, i32)> = members
            .iter()
            .enumerate()
            .map(|(index, member)| (index, member.row.turn.unwrap_or_default() as i32))
            .collect();
        for span in merge_adjacent_turns(&turns) {
            let span: Vec<&Member<'_>> = span.iter().map(|index| &members[*index]).collect();
            out.extend(Place::span(&span, order));
        }
    }
    out
}

pub(super) fn owners_first(places: &mut Vec<Place>, owners: &HashMap<String, String>) {
    if owners.is_empty() {
        return;
    }
    let mut moves = 0;
    let mut at = 0;
    while at < places.len() && moves <= places.len() * places.len() {
        let owner_at = owners
            .get(&places[at].uri)
            .and_then(|owner| places.iter().position(|place| &place.uri == owner))
            .filter(|&owner_at| owner_at > at);
        match owner_at {
            Some(owner_at) => {
                let owner = places.remove(owner_at);
                places.insert(at, owner);
                moves += 1;
            }
            None => at += 1,
        }
    }
}

async fn duplicate_owners(db: &LocalDb, places: &[Place]) -> HashMap<String, String> {
    let uris: HashMap<&str, &str> = places
        .iter()
        .filter_map(|place| Some((place.issue_id.as_deref()?, place.uri.as_str())))
        .collect();
    if uris.len() < 2 {
        return HashMap::new();
    }
    let ids: Vec<String> = uris.keys().map(|id| id.to_string()).collect();
    match cairn_core::internal::issues::duplicates::owners_of(db, &ids).await {
        Ok(owners) => owners
            .into_iter()
            .filter_map(|(duplicate, owner)| {
                Some((
                    uris.get(duplicate.as_str())?.to_string(),
                    uris.get(owner.as_str())?.to_string(),
                ))
            })
            .collect(),
        Err(error) => {
            log::debug!("search: reading duplicate closures failed: {error}");
            HashMap::new()
        }
    }
}

fn matched_in(index: &SearchIndex, terms: &QueryTerms, text: &str) -> u64 {
    let Ok(tokens) = index.analyze(text) else {
        return 0;
    };
    terms
        .terms
        .iter()
        .enumerate()
        .filter(|(_, term)| {
            tokens.iter().any(|token| {
                *token == term.text
                    || term.forms.iter().any(|form| form == token)
                    || (term.prefix && token.starts_with(term.text.as_str()))
            })
        })
        .fold(0, |mask, (bit, _)| mask | 1 << bit)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn semantic_places(
    db: &LocalDb,
    index: &SearchIndex,
    names: &Names,
    terms: &QueryTerms,
    scored: Vec<ScoredTurn>,
    filters: &SearchFilters,
    project_ids: &[String],
    timing: &mut SearchTiming,
) -> Vec<Place> {
    let mut hits = super::resolve_turns(db, scored, filters, timing).await;
    hits.retain(|hit| project_ids.contains(&hit.project_id));
    let keys: Vec<String> = hits.iter().map(|hit| hit.key.clone()).collect();
    let rows = match index.document_metadata(&keys).await {
        Ok(rows) => rows,
        Err(error) => {
            log::debug!("semantic search: reading the turns' metadata failed: {error}");
            timing.decline = Some(Decline::Failed);
            return Vec::new();
        }
    };
    if let Some(thread_id) = filters.thread_id.as_deref() {
        hits.retain(|hit| {
            rows.get(&hit.key).and_then(|row| row.thread_id.as_deref()) == Some(thread_id)
        });
    }
    for hit in &mut hits {
        hit.matched = matched_in(index, terms, &hit.snippet.text);
    }
    let mut out = gathered(
        hits,
        &rows,
        names,
        &HashMap::new(),
        None,
        Tiers::of(terms),
        SearchOrder::Relevance,
    );
    out.sort_by(|a, b| {
        b.rank
            .total_cmp(&a.rank)
            .then(b.created_at.cmp(&a.created_at))
            .then(a.uri.cmp(&b.uri))
    });
    out
}

fn coverage_first(a: ((u32, u32), f64, i64), b: ((u32, u32), f64, i64)) -> std::cmp::Ordering {
    b.0.cmp(&a.0).then(b.1.total_cmp(&a.1)).then(b.2.cmp(&a.2))
}

pub use cairn_core::internal::search_port::{IssueMatch, IssueMatches};

pub fn issue_matches(
    index: &SearchIndex,
    query: &str,
    project_ids: &[String],
    until: Option<i64>,
    exclude_keys: Vec<String>,
    depth: usize,
) -> Result<IssueMatches, String> {
    // WHY: the query is an issue's own prose, where quotation marks are not a demand for the phrase.
    let query = &cairn_db::storage::without_quotes(query);
    let terms = index
        .query_terms(query, false)
        .map_err(|error| format!("Search failed: {error}"))?;
    let tiers = Tiers::of(&terms);
    let filters = SearchFilters {
        content_types: Some(vec![SearchContentType::Issue.to_string()]),
        until,
        exclude_keys,
        limit: Some(depth),
        ..Default::default()
    };
    let hits = index
        .search_in_projects(query, Some(filters), project_ids)
        .map_err(|error| format!("Search failed: {error}"))?;
    let mut matches: Vec<IssueMatch> = hits
        .into_iter()
        .filter(|hit| hit.content_type == SearchContentType::Issue)
        .map(|hit| IssueMatch {
            covered: tiers.held(hit.matched).1,
            matched: hit.matched,
            issue_id: hit.id,
            rank: hit.rank,
            created_at: hit.created_at,
        })
        .collect();
    matches.sort_by(|a, b| {
        coverage_first(
            (tiers.held(a.matched), a.rank, a.created_at),
            (tiers.held(b.matched), b.rank, b.created_at),
        )
        .then(a.issue_id.cmp(&b.issue_id))
    });
    Ok(IssueMatches { matches, terms })
}

const SECTION_LENGTH: usize = 5;

fn outside_kind_names() -> Vec<&'static str> {
    let mut names = Vec::new();
    for content_type in SearchContentType::ALL
        .iter()
        .filter(|content_type| content_type.is_external())
    {
        let name = content_type.public_kind();
        if !names.contains(&name) {
            names.push(name);
        }
    }
    names
}

fn split_outside_kinds(filters: &mut SearchFilters, grant: &SearchGrant) -> Option<Vec<String>> {
    let is_outside = |content_type: &String| {
        content_type
            .parse::<SearchContentType>()
            .is_ok_and(|content_type| content_type.is_external())
    };
    let section: Vec<String> = match &filters.content_types {
        None => SearchContentType::ALL
            .iter()
            .filter(|content_type| content_type.is_external())
            .filter(|content_type| !grant.excludes(content_type.public_kind()))
            .map(|content_type| content_type.to_string())
            .collect(),
        Some(types) => {
            let (outside, records): (Vec<String>, Vec<String>) =
                types.iter().cloned().partition(is_outside);
            if records.is_empty() {
                return None;
            }
            filters.content_types = Some(records);
            outside
        }
    };
    (!section.is_empty()).then_some(section)
}

async fn filters_for_section(
    args: &FilterArgs,
    scope: &Scope,
    grant: &SearchGrant,
    db: &LocalDb,
    types: Vec<String>,
) -> Result<SearchFilters, String> {
    let mut filters = index_filters(db, scope, args, grant).await?;
    filters.content_types = Some(types);
    filters.limit = Some(SECTION_LENGTH + TABLE_YIELD);
    Ok(filters)
}

struct OutsideSection {
    places: Vec<Place>,
    total: Counted,
}

impl OutsideSection {
    fn render(&self) -> String {
        let scrubber = Scrubber::new();
        let mut out = format!(
            "\n\nAlso in files, help, the library and database tables ({} of {}); add kind={} to search only these:",
            self.places.len(),
            self.total,
            outside_kind_names().join(",")
        );
        for (index, place) in self.places.iter().enumerate() {
            out.push_str(&format!(
                "\n  {}. {}",
                index + 1,
                scrubber.scrub(&place_head(place))
            ));
            if let Some(excerpt) = place_excerpt(place) {
                out.push_str("\n     ");
                out.push_str(&scrubber.scrub(&excerpt));
            }
        }
        out.push('\n');
        out
    }
}

async fn outside_section(
    readable: &Readable<'_>,
    index: &Arc<SearchIndex>,
    names: &Names,
    query: &str,
    mut filters: SearchFilters,
    project_ids: &[String],
) -> Result<Option<OutsideSection>, String> {
    let found = readable
        .ranked(
            index,
            names,
            query,
            &mut filters,
            project_ids,
            Completeness::Unasked,
        )
        .await?;
    let total = readable
        .count(index, query, &filters, project_ids, COUNTED_MATCHES)
        .await?;
    Ok(Some(OutsideSection {
        places: found.places,
        total,
    }))
}

fn stored_result(place: &Place) -> StoredResult {
    StoredResult {
        uri: place.uri.clone(),
        kind: place.kind.clone(),
    }
}

const SELECTED_FILE_DEPTH: usize = 2_000;

struct FileSelection {
    root: String,
    glob: Option<globset::GlobSet>,
}

impl FileSelection {
    fn new(tree: &Tree) -> Result<Self, String> {
        Ok(Self {
            root: tree.path.trim_matches('/').to_string(),
            glob: tree
                .glob
                .as_deref()
                .map(cairn_symbols::search_util::build_glob_matcher)
                .transpose()?,
        })
    }

    fn holds(&self, path: &str) -> bool {
        let inside = if self.root.is_empty() || path == self.root {
            path
        } else {
            match path
                .strip_prefix(self.root.as_str())
                .and_then(|rest| rest.strip_prefix('/'))
            {
                Some(inside) => inside,
                None => return false,
            }
        };
        self.glob.as_ref().is_none_or(|glob| {
            glob.is_match(inside)
                || inside
                    .rsplit('/')
                    .next()
                    .is_some_and(|name| glob.is_match(name))
        })
    }
}

fn file_hit_path(uri: &str) -> Option<&str> {
    let path = uri.strip_prefix("file:")?;
    Some(path.split_once('?').map_or(path, |(path, _)| path))
}

fn same_place(a: &Place, b: &Place) -> bool {
    if a.uri == b.uri {
        return match (a.span_time, b.span_time) {
            (Some((a_start, a_end)), Some((b_start, b_end))) => {
                b_start <= a_end + SPAN_TIME_GAP && a_start <= b_end + SPAN_TIME_GAP
            }
            _ => true,
        };
    }
    if a.kind != "chat_turn" || b.kind != "chat_turn" || a.job_id.is_none() || a.job_id != b.job_id
    {
        return false;
    }
    let gap = i64::from(SPAN_TURN_GAP);
    match (a.turns, b.turns) {
        (Some((a_start, a_end)), Some((b_start, b_end))) => {
            b_start <= a_end + gap && a_start <= b_end + gap
        }
        _ => false,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Fusion {
    CoverageFirst,
    #[cfg_attr(not(test), allow(dead_code))]
    CoverageTiers,
    #[cfg_attr(not(test), allow(dead_code))]
    Reciprocal,
}

#[cfg(test)]
impl Fusion {
    pub(super) const ALL: [Self; 3] = [Self::CoverageFirst, Self::CoverageTiers, Self::Reciprocal];

    pub(super) fn label(self) -> &'static str {
        match self {
            Self::CoverageFirst => "R1 coverage first",
            Self::CoverageTiers => "R2 coverage tiers",
            Self::Reciprocal => "R3 reciprocal rank",
        }
    }
}

pub(super) const BLENDED: Fusion = Fusion::CoverageFirst;

pub(super) fn fuse(
    text: Vec<Place>,
    meaning: Vec<Place>,
    counted: u64,
    rule: Fusion,
) -> Vec<Place> {
    if meaning.is_empty() {
        return text;
    }
    struct Entry {
        place: Place,
        text: Option<usize>,
        meaning: Option<usize>,
    }
    let mut entries: Vec<Entry> = text
        .into_iter()
        .enumerate()
        .map(|(position, place)| Entry {
            place,
            text: Some(position),
            meaning: None,
        })
        .collect();
    for (position, place) in meaning.into_iter().enumerate() {
        match entries
            .iter_mut()
            .find(|entry| entry.meaning.is_none() && same_place(&entry.place, &place))
        {
            Some(entry) => entry.meaning = Some(position),
            None => entries.push(Entry {
                place,
                text: None,
                meaning: Some(position),
            }),
        }
    }
    let reciprocal = |entry: &Entry| -> f64 {
        [entry.text, entry.meaning]
            .into_iter()
            .flatten()
            .map(|position| 1.0 / (RRF_DAMPING + position as f64 + 1.0))
            .sum()
    };
    let covered = |entry: &Entry| (entry.place.matched & counted).count_ones();
    let whole = |entry: &Entry| counted != 0 && covered(entry) == counted.count_ones();
    let at = |position: Option<usize>| position.unwrap_or(usize::MAX);
    let best = |entry: &Entry| at(entry.text).min(at(entry.meaning));
    entries.sort_by(|a, b| {
        let first = match rule {
            Fusion::CoverageFirst => whole(b).cmp(&whole(a)).then_with(|| {
                if whole(a) && whole(b) {
                    at(a.text)
                        .cmp(&at(b.text))
                        .then(at(a.meaning).cmp(&at(b.meaning)))
                } else {
                    std::cmp::Ordering::Equal
                }
            }),
            Fusion::CoverageTiers => covered(b).cmp(&covered(a)),
            Fusion::Reciprocal => std::cmp::Ordering::Equal,
        };
        first
            .then_with(|| reciprocal(b).total_cmp(&reciprocal(a)))
            .then_with(|| best(a).cmp(&best(b)))
            .then_with(|| a.text.is_none().cmp(&b.text.is_none()))
            .then_with(|| b.place.created_at.cmp(&a.place.created_at))
            .then_with(|| a.place.uri.cmp(&b.place.uri))
    });
    entries.into_iter().map(|entry| entry.place).collect()
}

#[allow(clippy::too_many_arguments)]
async fn ranked(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    scope: &Scope,
    scope_uri: &str,
    grant: &SearchGrant,
    query: &str,
    params: &[QueryParam],
    limits: ReadLimits,
    mut timing: SearchTiming,
    files: Option<(&Tree, &str)>,
) -> Result<super::Answer, String> {
    let started = timing.started();
    let selected = files
        .map(|(tree, _)| FileSelection::new(tree))
        .transpose()?;
    let query = query.trim();
    if query.is_empty() {
        return Err("q= is empty; give the words to search for".to_string());
    }
    let limit = parse_limit(params, limits, DEFAULT_HITS, MAX_HITS)?;
    let offset = parse_offset(
        params,
        (limits == ReadLimits::Paged).then_some(MAX_RANKED_OFFSET),
        "a ranked read re-ranks from the top for every page, so narrow the search (kind=, \
         since=, issue=, thread=) instead of paging deeper",
    )?;
    let wanted = limit.map(|limit| {
        offset
            .saturating_add(limit)
            .saturating_add(1)
            .max(STORED_DEPTH)
    });
    let semantic = cairn_common::query::parse_flag(
        params
            .iter()
            .rev()
            .find(|p| p.key == "semantic")
            .map(|p| p.value.as_str()),
        "semantic",
    )?
    .unwrap_or(false);
    let args = FilterArgs::parse(
        params
            .iter()
            .filter(|p| FILTER_KEYS.contains(&p.key.as_str()))
            .map(|p| (p.key.as_str(), p.value.as_str())),
        "q=",
    )?;
    if semantic && args.authored.is_some() {
        return Err("authored=operator is lexical only; remove &semantic".to_string());
    }
    let db = &orch.db.local;
    let index = &orch.db.search_index();
    let mut filters = index_filters(db, scope, &args, grant).await?;
    filters
        .exclude_keys
        .extend(super::asking_turn_keys(orch, request).await);
    let section_filters = match (offset, split_outside_kinds(&mut filters, grant)) {
        (0, Some(types)) if args.authored.is_none() && !args.order.is_dated() => {
            Some(filters_for_section(&args, scope, grant, db, types).await?)
        }
        _ => None,
    };

    let no_files = args
        .kinds
        .as_ref()
        .is_some_and(|kinds| kinds.iter().any(|kind| kind == grant::FILE_KIND))
        && grant.excludes(grant::FILE_KIND);

    timing.web.redirect = super::run::take_redirect();
    filters.limit = match &selected {
        Some(_) => Some(SELECTED_FILE_DEPTH),
        None => candidate_limit(&filters, wanted, limits),
    };
    let quoted = cairn_db::storage::quotes_phrase(query);
    let order = args.order;
    let exact = quoted || order.is_dated();
    let pending = match (semantic, semantic_applies(&filters) && !exact) {
        (true, true) => Some(
            SemanticLane {
                db: orch.db.local.clone(),
                search: orch.semantic_search().clone(),
                embedder: orch.embedder(),
            }
            .start(
                query,
                filters.project_id.clone(),
                filters.limit,
                started + SEMANTIC_DEADLINE,
            ),
        ),
        (true, false) => {
            timing.decline = Some(if exact {
                Decline::Exact
            } else {
                Decline::Filtered
            });
            None
        }
        (false, _) => None,
    };
    let lexical_started = Instant::now();
    let names = Names::load(db).await?;
    let deny = orch.sandbox_deny_read();
    let readable = Readable::new(grant, &orch.config_dir, &deny, db);
    let listed = async {
        let found = readable
            .lexical(index, &names, query, &mut filters, &scope.project_ids)
            .await;
        (found, elapsed_ms(lexical_started))
    };
    let beside = async {
        let Some(filters) = section_filters else {
            return Ok((None, None));
        };
        let section_started = Instant::now();
        let section =
            outside_section(&readable, index, &names, query, filters, &scope.project_ids).await?;
        Ok::<_, String>((section, Some(elapsed_ms(section_started))))
    };
    let ((lexical, lexical_ms), section) = tokio::join!(Box::pin(listed), Box::pin(beside));
    let lexical = lexical?;
    let (section, section_ms) = section?;
    timing.lexical_ms = Some(lexical_ms);
    timing.section_ms = section_ms;
    let rule = matching_rule(&lexical.terms, &lexical.places, order);
    let complete = lexical.complete;
    let thin = super::thin::thin(
        &lexical.terms,
        lexical.places.iter().map(|place| place.matched),
    );
    let counted = lexical.terms.counted_mask();
    let mut places = match pending {
        None => lexical.places,
        Some(pending) if lexical.places.is_empty() => {
            pending.abandon();
            lexical.places
        }
        Some(pending) => match pending.finish(&mut timing).await {
            Err(_) => lexical.places,
            Ok(scored) => {
                let meaning = semantic_places(
                    db,
                    index,
                    &names,
                    &lexical.terms,
                    scored,
                    &filters,
                    &scope.project_ids,
                    &mut timing,
                )
                .await;
                let fuse_started = Instant::now();
                let fused = fuse(lexical.places, meaning, counted, BLENDED);
                timing.fuse_ms = Some(elapsed_ms(fuse_started));
                fused
            }
        },
    };
    if !order.is_dated() {
        let owners = duplicate_owners(db, &places).await;
        owners_first(&mut places, &owners);
    }
    let lexical_only = timing.decline.filter(|_| semantic);
    let meaning_ranked = semantic && lexical_only.is_none();
    if let Some(selected) = &selected {
        places.retain(|place| file_hit_path(&place.uri).is_some_and(|path| selected.holds(path)));
    }
    // WHY: the lists were found before the semantic wait, against the credentials and settings of
    // that moment. A path can become a link to a credential since, so a new guard has the last word.
    let deny = orch.sandbox_deny_read();
    let section = Readable::new(grant, &orch.config_dir, &deny, db)
        .check_output(&mut places, section)
        .await;
    let total = (complete && !meaning_ranked).then_some(places.len());
    let end = limit
        .map_or(places.len(), |limit| offset.saturating_add(limit))
        .min(places.len());
    let more = places.len() > end;
    let page = &places[offset.min(places.len())..end];
    let records = orch.search_records();
    let id = reads::mint(records, &orch.db.local);
    let notes: Vec<String> = [
        rule,
        uncounted_note(total, more, !page.is_empty(), meaning_ranked).map(str::to_string),
        no_files.then(|| grant::NO_FILES.to_string()),
        lexical_only.map(Decline::line),
    ]
    .into_iter()
    .flatten()
    .collect();
    let empty_hint = match (semantic, args.authored) {
        (_, Some(AuthoredSearch::Operator)) => Some(
            "Only verified operator words match. For transcript context, remove \
             authored=operator and use kind=chat_turn; those hits do not establish authorship.",
        ),
        (_, None) if quoted => Some(
            "A quoted phrase matches only its exact words, together and in order. Drop the quotes \
             to match the words apart.",
        ),
        (_, None) if order.is_dated() => Some(
            "An order by date lists only documents holding every word. Drop `order` for the best \
             partial matches.",
        ),
        (false, None) => {
            Some("Matching is lexical. Set `semantic` to also match by meaning (about 1 s slower).")
        }
        (true, None) => None,
    };
    let (mut body, unit_ends) = render_places(page, offset, &notes, empty_hint);
    let section_results: Vec<StoredResult> = section
        .iter()
        .flat_map(|section| section.places.iter().map(stored_result))
        .collect();
    if let Some(section) = section {
        body.push_str(&section.render());
    }
    if let Some(reason) = thin.filter(|_| args.authored.is_none() && !order.is_dated()) {
        match super::outbound::check(orch, request, scope, params, query).await {
            Ok(()) => {
                match super::web::run(orch, request, query, 0, 5, true, &mut timing.web).await {
                    Ok(reply) => {
                        if let Some(provider) = reply.provider {
                            let mut web_timing = SearchTiming::starting_at(started);
                            web_timing.web = timing.web.clone();
                            web_timing.web.redirect = None;
                            web_timing.web.call = timing.web.call.take();
                            super::run::record_web(orch, request, web_timing, reply.results);
                            body.push_str(&format!("\n\nNothing much here ({}). This query was sent to {provider}.\n{}\nSet `local` to keep a search local, or search the web scope for more.", reason.description(), reply.page.body));
                        }
                    }
                    Err(error) => {
                        body.push_str(&format!("\n\n{error}. Search the web scope to try again."));
                    }
                }
            }
            Err(_) if !super::web::has_provider(orch) => {
                timing.web.status = Some("unconfigured");
            }
            Err(refusal) => {
                timing.web.status = Some("refused");
                timing.web.refusal = Some(refusal.name());
                if let Some(hint) = refusal.hint() {
                    body.push_str(&format!("\n\nWeb results were not fetched ({hint}). Search the web scope to send it anyway."));
                }
            }
        }
    }
    let results: Vec<StoredResult> = places
        .iter()
        .take(STORED_DEPTH)
        .map(stored_result)
        .collect();
    let continue_at = match (id, limit) {
        (Some(id), Some(limit)) if offset < results.len() => Some(format!(
            "{}?limit={limit}",
            cairn_uri::build_stored_search_uri(id)
        )),
        _ => None,
    };
    if let Some(id) = id {
        if let Some(run_id) = request.run_id.as_deref() {
            records.remember(run_id, id, &results);
            records.remember_section(run_id, id, &section_results);
        }
        reads::record(
            orch.db.local.clone(),
            records.clone(),
            SearchRecord {
                id,
                created_at: reads::now_ms(),
                scope_kind: scope.kind(),
                mode: if semantic {
                    Mode::Blended
                } else {
                    Mode::Lexical
                },
                total_ms: timing.total_ms(),
                hits: places.len(),
                run_id: request.run_id.clone(),
                project_id: scope.project.as_ref().map(|(id, _)| id.clone()),
                scope_uri: scope_uri.to_string(),
                query: query.to_string(),
                filters: match files {
                    Some((_, replay)) => replay.to_string(),
                    None => canonical_filters(params, semantic),
                },
                results,
                section: section_results,
                tree: None,
                timing,
            },
        );
    } else {
        reads::record_call(orch.db.local.clone(), timing.web.call);
    }
    Ok(super::Answer {
        page: RecordPage {
            body,
            noun: "hits",
            offset,
            limit,
            shown: page.len(),
            total,
            more,
            prelude_lines: None,
            unit_ends: Some(unit_ends),
            continue_at,
        },
        kept: id,
    })
}

pub(super) fn canonical_filters(params: &[QueryParam], semantic: bool) -> String {
    let filters: Vec<QueryParam> = FILTER_KEYS
        .iter()
        .filter_map(|key| {
            param(params, key).map(|value| QueryParam {
                key: (*key).to_string(),
                value: value.trim().to_string(),
            })
        })
        .collect();
    let mut out = cairn_common::query::encode_query_params(&filters);
    for (key, present) in [
        ("semantic", semantic),
        ("local", param(params, "local").is_some()),
    ] {
        if present {
            if !out.is_empty() {
                out.push('&');
            }
            out.push_str(key);
        }
    }
    out
}

fn uncounted_note(
    total: Option<usize>,
    more: bool,
    shows_hits: bool,
    meaning_ranked: bool,
) -> Option<&'static str> {
    if total.is_some() || more || !shows_hits {
        return None;
    }
    Some(if meaning_ranked {
        "Matching by meaning has no count: these are the closest documents, not every one."
    } else {
        "More documents match than this ranking reached; narrow the query (kind=, since=, issue=) to reach them."
    })
}

fn render_places(
    places: &[Place],
    offset: usize,
    notes: &[String],
    empty_hint: Option<&str>,
) -> (String, Vec<usize>) {
    let scrubber = Scrubber::new();
    let mut out = String::new();
    let mut unit_ends = Vec::with_capacity(places.len());
    for (index, place) in places.iter().enumerate() {
        if index > 0 {
            out.push('\n');
        }
        out.push_str(&format!(
            "{}. {}",
            offset + index + 1,
            scrubber.scrub(&place_head(place))
        ));
        if let Some(excerpt) = place_excerpt(place) {
            out.push_str("\n   ");
            out.push_str(&scrubber.scrub(&excerpt));
        }
        unit_ends.push(record_end(&out));
    }
    if places.is_empty() {
        out.push_str("No hits.");
    }
    if !notes.is_empty() {
        out.push_str("\n\n");
        out.push_str(&notes.join("\n"));
    }
    if let Some(hint) = empty_hint.filter(|_| places.is_empty()) {
        out.push_str("\n\n");
        out.push_str(hint);
    }
    out.push('\n');
    (out, unit_ends)
}

fn place_head(place: &Place) -> String {
    let mut facets = Vec::new();
    if let Some(matched) = place.earlier_version {
        facets.push(format!(
            "matched an earlier version, {}",
            format_time(matched)
        ));
    }
    if !place.role.is_empty() {
        facets.push(place.role.clone());
    }
    if place.changed_on_branch {
        facets.push(
            "changed on your branch; read file:PATH for your branch's text"
                .replace("PATH", file_hit_path(&place.uri).unwrap_or_default()),
        );
    }
    match place.turns {
        Some((start, end)) if start == end => {
            if !place.uri.ends_with(&format!("/turn/{start}")) {
                facets.push(format!("turn {start}"));
            }
        }
        Some((start, end)) => facets.push(format!("turns {start}\u{2013}{end}")),
        None => {}
    }
    let mut head = row_head(
        &place.uri,
        &place.kind,
        &place.title,
        place.created_at,
        &facets,
    );
    if place.matches > 1 {
        head.push_str(&format!(" ({} matches)", place.matches));
    }
    head
}

fn place_excerpt(place: &Place) -> Option<String> {
    let text = place.snippet.text.as_str();
    if text.is_empty() {
        return None;
    }
    let Some(name) = hit_name(&place.kind, &place.title, &place.uri) else {
        return Some(text.to_string());
    };
    let shown = name.passage();
    let passage = place.snippet.passage();
    if passage.is_empty() || shown.contains(passage) {
        return None;
    }
    let rest = text
        .strip_prefix(shown)
        .filter(|rest| rest.is_empty() || rest.starts_with(char::is_whitespace))
        .map(str::trim_start)
        .unwrap_or(text);
    (!rest.is_empty()).then(|| rest.to_string())
}

const NAMED_KINDS: &[&str] = &[
    "question",
    "request",
    "issue",
    "tenet",
    "post",
    "message",
    "file",
    "help",
    "skill",
    "agent",
    "workflow",
    "response",
    "route",
    "artifact",
    grant::DB_TABLE_KIND,
];

const NAME_CHARS: usize = 130;

fn collapsed(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn hit_name(kind: &str, title: &str, uri: &str) -> Option<Excerpt> {
    if !NAMED_KINDS.contains(&kind) {
        return None;
    }
    let title = collapsed(title);
    if title.is_empty()
        || (kind == "post" && title == "Post")
        || (kind != "artifact" && uri.contains(&title))
    {
        return None;
    }
    let name = Excerpt::head(&title, NAME_CHARS);
    (!name.passage().is_empty()).then_some(name)
}

pub(super) fn address_names_kind(kind: &str, uri: &str) -> bool {
    use cairn_uri::ResourceKind as R;
    if kind == grant::FILE_KIND {
        return uri.starts_with("file:");
    }
    let Some(resource) =
        parse_uri(uri).and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok())
    else {
        return false;
    };
    let at = resource.kind();
    match kind {
        "issue" => at == R::Issue,
        "comment" => matches!(at, R::IssueComment | R::PostComment),
        "artifact" => matches!(at, R::NodeArtifact | R::TaskArtifact),
        "chat_turn" => matches!(
            at,
            R::NodeChatTurn | R::TaskChatTurn | R::NodeChat | R::TaskChat
        ),
        "message" => at == R::ProjectMessage,
        "post" => at == R::Post,
        "tenet" => at == R::ProjectTenet,
        "thread" => at == R::Thread,
        "notice" => at == R::ProjectNotices,
        "request" => at == R::Request,
        "question" => matches!(at, R::NodeQuestion | R::TaskQuestion | R::ThreadQuestion),
        "thread_row" => matches!(at, R::ThreadDbRow | R::ThreadDbTable),
        "help" => at == R::Help,
        "skill" => matches!(at, R::Skill | R::ProjectSkill),
        "agent" => matches!(at, R::Agent | R::ProjectAgent),
        "addon" => matches!(at, R::Addon | R::ProjectAddon),
        "workflow" => matches!(at, R::Workflow | R::ProjectWorkflow),
        "response" => matches!(at, R::Response | R::ProjectResponse),
        "route" => matches!(at, R::Route | R::ProjectRoute),
        grant::DB_TABLE_KIND => at == R::Db && uri.contains("?table="),
        _ => false,
    }
}

pub(super) fn row_head(
    uri: &str,
    kind: &str,
    title: &str,
    created_at: i64,
    facets: &[String],
) -> String {
    let mut head = uri.to_string();
    if let Some(name) = hit_name(kind, title, uri) {
        head.push_str("  ");
        head.push_str(&name.text);
    }
    if !address_names_kind(kind, uri) {
        head.push_str(" · ");
        head.push_str(kind);
    }
    if created_at > 0 {
        head.push_str(" · ");
        head.push_str(&format_time(created_at));
    }
    for facet in facets {
        head.push_str(" · ");
        head.push_str(facet);
    }
    head
}

pub(super) fn format_time(created_at: i64) -> String {
    cairn_core::internal::clock::stamp(created_at).unwrap_or_else(|| created_at.to_string())
}

pub(super) struct Scrubber {
    snapshot: std::sync::Arc<cairn_common::security::registry::RegistrySnapshot>,
}

impl Scrubber {
    pub(super) fn new() -> Self {
        Self {
            snapshot: cairn_common::security::registry::registry().snapshot(),
        }
    }

    pub(super) fn scrub(&self, text: &str) -> String {
        let mut found = cairn_common::security::registry::Detections::new();
        self.snapshot
            .scrub_str(text, &mut found)
            .unwrap_or_else(|| text.to_string())
    }
}

#[cfg(test)]
mod order_tests;

#[cfg(test)]
mod local_time_tests {
    use super::*;

    fn versions(hits: &[(&str, f64, i64)]) -> String {
        let row = |key: &str, created_at: i64| SearchDocumentMeta {
            key: key.to_string(),
            kind: "artifact".to_string(),
            project_id: "p".to_string(),
            issue: Some(7),
            thread_id: None,
            job_id: Some("job".to_string()),
            node: Some("1/builder".to_string()),
            turn: None,
            role: String::new(),
            title: "plan".to_string(),
            uri_base: "project".to_string(),
            uri_tail: "/7/1/builder/artifact".to_string(),
            authored_uri_tail: None,
            created_at,
            parties: Vec::new(),
        };
        let rows: HashMap<String, SearchDocumentMeta> = [("v1", 10), ("v2", 20), ("v3", 30)]
            .into_iter()
            .map(|(id, time)| (format!("event:{id}"), row(&format!("event:{id}"), time)))
            .collect();
        let hits = hits
            .iter()
            .map(|(id, rank, time)| {
                SearchIndexHit::transcript(
                    id.to_string(),
                    "p".to_string(),
                    None,
                    None,
                    "plan".to_string(),
                    Excerpt {
                        text: format!("excerpt of {id}"),
                        highlights: Vec::new(),
                    },
                    *rank,
                    *time,
                )
            })
            .collect();
        let names = Names {
            projects: HashMap::from([("p".to_string(), "proj".to_string())]),
            threads: HashMap::new(),
        };
        let newest = HashMap::from([(
            DocumentAddress {
                project_id: "p".to_string(),
                thread_id: None,
                uri_base: "project".to_string(),
                uri_tail: "/7/1/builder/artifact".to_string(),
            },
            30,
        )]);
        let places = places(
            hits,
            &rows,
            &names,
            Tiers::default(),
            &newest,
            None,
            SearchOrder::Relevance,
        );
        render_places(&places, 0, &[], None).0
    }

    #[test]
    fn an_artifact_is_one_hit_across_its_versions() {
        let all = versions(&[("v1", 1.0, 10), ("v2", 3.0, 20), ("v3", 2.0, 30)]);
        assert_eq!(
            all.matches("cairn://p/proj/7/1/builder/artifact").count(),
            1
        );
        assert!(all.contains("(3 matches)"), "{all}");
        assert!(all.contains("excerpt of v2"), "{all}");
        assert!(all.contains("matched an earlier version"), "{all}");

        let first_only = versions(&[("v1", 1.0, 10)]);
        assert!(
            first_only.starts_with("1. cairn://p/proj/7/1/builder/artifact  plan · "),
            "{first_only}"
        );
        assert!(
            first_only.contains(&format!("matched an earlier version, {}", format_time(10))),
            "{first_only}"
        );

        let current = versions(&[("v3", 2.0, 30), ("v1", 1.0, 10)]);
        assert!(!current.contains("earlier version"), "{current}");
    }

    #[tokio::test]
    async fn artifact_provenance_is_per_artifact_on_both_read_paths() {
        let db = cairn_core_base::storage::migrated_test_db("search-artifact-versions.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('pa', 'w', 'A', 'a', '/tmp/a', 1, 1), ('pb', 'w', 'B', 'b', '/tmp/b', 1, 1);
             INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
               VALUES ('issue-a', 'pa', 7, 'A seven', 1, 1), ('issue-b', 'pb', 7, 'B seven', 1, 1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('exec-a', 'r', 'issue-a', 'pa', 'running', 1, 1),
                      ('exec-b', 'r', 'issue-b', 'pb', 'running', 1, 1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, node_name, uri_segment,
                              created_at, updated_at)
               VALUES ('job-a', 'exec-a', 'issue-a', 'pa', 'running', 'Builder', 'builder', 1, 1),
                      ('job-b', 'exec-b', 'issue-b', 'pb', 'running', 'Builder', 'builder', 1, 1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES ('th-x', 'pa', 'xray', 1, 1), ('th-y', 'pa', 'yank', 1, 1);
             INSERT INTO jobs(id, project_id, status, thread_id, created_at, updated_at)
               VALUES ('job-x', 'pa', 'running', 'th-x', 1, 1),
                      ('job-y', 'pa', 'running', 'th-y', 1, 1);
             INSERT INTO artifacts(id, job_id, artifact_type, data, created_at, updated_at)
               VALUES ('a-1', 'job-a', 'plan', '{\"content\":\"oldword quill\"}', 100, 100),
                      ('a-2', 'job-a', 'plan', '{\"content\":\"quill\"}', 150, 150),
                      ('b-1', 'job-b', 'plan', '{\"content\":\"quill elsewhere\"}', 200, 200),
                      ('x-1', 'job-x', 'plan', '{\"content\":\"kestrel\"}', 100, 100),
                      ('y-1', 'job-y', 'plan', '{\"content\":\"unrelated\"}', 400, 400);",
        )
        .await
        .unwrap();
        let index_dir = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
        index.rebuild(&db).await.unwrap();
        let projects = vec!["pa".to_string()];
        let filters = || SearchFilters {
            content_types: Some(vec!["artifact".to_string()]),
            limit: Some(10),
            ..Default::default()
        };
        let shape = |places: Vec<Place>| -> Vec<(i64, Option<i64>, usize)> {
            places
                .into_iter()
                .map(|place| (place.created_at, place.earlier_version, place.matches))
                .collect()
        };
        for (query, expected) in [
            ("quill", vec![(150, None, 2)]),
            ("oldword", vec![(150, Some(100), 1)]),
            ("kestrel", vec![(100, None, 1)]),
        ] {
            let names = Names::load(&db).await.unwrap();
            let text = lexical(&index, &names, query, filters(), &projects)
                .await
                .unwrap()
                .places;
            assert_eq!(text.len(), 1, "{query}: one place");
            assert_eq!(shape(text), expected, "{query}");
        }
    }

    #[tokio::test]
    async fn a_ranked_read_records_its_phases_and_survives_a_failed_record() {
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use std::sync::Arc;

        let config = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(config.path().join("search-reads.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('pa', 'w', 'A', 'a', '/tmp/a', 1, 1);
             INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
               VALUES ('issue-a', 'pa', 7, 'quill feathers', 1, 1);",
        )
        .await
        .unwrap();
        let index = SearchIndex::open_or_create(config.path().join("index")).unwrap();
        index.rebuild(&db).await.unwrap();
        let db = Arc::new(db);
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(db.clone(), Arc::new(index))),
            Arc::new(TestServicesBuilder::new().build()),
            config.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        reads::reserved(orch.search_records(), &db).await;
        let request = McpCallbackRequest {
            cwd: "/tmp".to_string(),
            run_id: Some("run-bench".to_string()),
            tool: "read".to_string(),
            payload: serde_json::Value::Null,
            tool_use_id: None,
            callback_id: None,
            thread_id: None,
            answer_bound_ms: None,
            origin: None,
        };
        let resource = CairnResource::ProjectSearch {
            project: "a".to_string(),
        };
        let params = [QueryParam {
            key: "q".to_string(),
            value: "quill".to_string(),
        }];

        let read = page(&orch, &request, &resource, &params).await.unwrap();
        assert!(read.body.contains("cairn://p/a/7"), "{}", read.body);
        let mut recorded = Vec::new();
        for _ in 0..200 {
            recorded = db
                .query_all(
                    "SELECT scope_kind, mode, lexical_ms IS NOT NULL, embed_ms, total_ms, hits, \
                     caller FROM search_reads",
                    (),
                    |row| {
                        Ok((
                            row.text(0)?,
                            row.text(1)?,
                            row.i64(2)?,
                            row.opt_i64(3)?,
                            row.i64(4)?,
                            row.i64(5)?,
                            row.opt_text(6)?,
                        ))
                    },
                )
                .await
                .unwrap();
            if !recorded.is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let [(scope_kind, mode, lexical, embed_ms, total_ms, hits, caller)] = &recorded[..] else {
            panic!("one row per read: {recorded:?}");
        };
        assert_eq!((scope_kind.as_str(), mode.as_str()), ("project", "lexical"));
        assert_eq!(*lexical, 1, "the text lane's phase is recorded");
        assert_eq!(*embed_ms, None, "a lexical read never embeds");
        assert!(*total_ms >= 0);
        assert_eq!(*hits, 1);
        assert_eq!(caller, &reads::caller_of(Some("run-bench")));

        let hits = |body: &str| -> Vec<String> {
            body.lines()
                .filter(|line| {
                    line.split_once(". ")
                        .is_some_and(|(number, _)| number.parse::<usize>().is_ok())
                })
                .filter_map(|line| line.split_whitespace().nth(1).map(str::to_string))
                .collect()
        };
        let blended_params = [
            params[0].clone(),
            QueryParam {
                key: "semantic".to_string(),
                value: String::new(),
            },
        ];
        let blended = page(&orch, &request, &resource, &blended_params)
            .await
            .unwrap();
        assert!(
            blended.body.starts_with("1. ")
                && blended
                    .body
                    .lines()
                    .any(|line| line.starts_with("Lexical only: ")),
            "{}",
            blended.body
        );
        assert_eq!(
            blended.total, read.total,
            "a text-only fallback counts as plain search does"
        );
        assert_eq!(read.total, Some(hits(&read.body).len()));
        assert_eq!(hits(&blended.body), hits(&read.body));

        let (scope_ms, section_ms) = db
            .query_one(
                "SELECT scope_ms, section_ms FROM search_reads ORDER BY id LIMIT 1",
                (),
                |row| Ok((row.opt_i64(0)?, row.opt_i64(1)?)),
            )
            .await
            .unwrap();
        assert!(scope_ms.is_some() && section_ms.is_some());

        let batch = crate::search::SearchBatch::new(reads::Carrier::Search, 2);
        let kinds = |kind: &str| {
            let mut params = params.to_vec();
            params.push(QueryParam {
                key: "kind".to_string(),
                value: kind.to_string(),
            });
            params
        };
        batch
            .hold(page(&orch, &request, &resource, &kinds("issue,skill")))
            .await
            .unwrap();
        assert!(
            batch.files.get().is_none(),
            "a search that cannot return files resolves no file scope"
        );
        batch
            .hold(page(&orch, &request, &resource, &kinds("issue,file")))
            .await
            .unwrap();
        assert!(batch.files.get().is_some());

        let shared = crate::search::SearchBatch::new(reads::Carrier::Search, 2);
        let held = grant::RunFiles {
            run_project: Some("pa".to_string()),
            files: Some(grant::FileScope {
                project_id: "pa".to_string(),
                ..Default::default()
            }),
        };
        assert!(shared.files.set(held).is_ok());
        let scoped = || grant::for_caller(&request).with_file_scope(&orch, &request);
        assert_eq!(shared.hold(scoped()).await.file_project(), Some("pa"));
        assert_eq!(
            scoped().await.file_project(),
            None,
            "another call resolves its own"
        );

        db.execute_batch("DROP TABLE search_reads").await.unwrap();
        let read = page(&orch, &request, &resource, &params).await.unwrap();
        assert!(read.body.contains("cairn://p/a/7"), "{}", read.body);
    }

    #[test]
    fn only_a_search_that_can_return_files_needs_their_scope() {
        let asks = |pairs: &[(&str, &str)]| {
            let params: Vec<QueryParam> = pairs
                .iter()
                .map(|(key, value)| QueryParam {
                    key: key.to_string(),
                    value: value.to_string(),
                })
                .collect();
            can_return_files(&params)
        };
        assert!(asks(&[("q", "quill")]));
        assert!(asks(&[("kind", "file")]));
        assert!(asks(&[("kind", "issue, file")]));
        assert!(asks(&[("kind", "file"), ("authored", "operator")]));
        assert!(!asks(&[("kind", "issue,post,tenet,chat_turn")]));
        assert!(!asks(&[("kind", "skill")]));
        assert!(!asks(&[("authored", "operator")]));
    }

    #[tokio::test]
    async fn work_off_the_task_overlaps_with_its_siblings() {
        let (to_a, from_b) = std::sync::mpsc::channel();
        let (to_b, from_a) = std::sync::mpsc::channel();
        let pass = |tell: std::sync::mpsc::Sender<()>, hear: std::sync::mpsc::Receiver<()>| {
            super::super::off_task(move || {
                let _ = tell.send(());
                let heard = hear
                    .recv_timeout(std::time::Duration::from_secs(20))
                    .is_ok();
                (heard, tell)
            })
        };
        let (a, b) = tokio::join!(pass(to_b, from_b), pass(to_a, from_a));
        assert!(
            a.unwrap().0 && b.unwrap().0,
            "both passes were running at once"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_path_that_became_a_credential_after_ranking_leaves_both_lists() {
        let outbox = cairn_core_base::storage::migrated_test_db("search-late-link.db").await;
        let (home, checkout) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let root = checkout.path().canonicalize().unwrap();
        let credential = home.path().join("mcp_auth_secret");
        std::fs::write(&credential, "first").unwrap();
        for name in ["kept.txt", "hard.txt", "soft.txt"] {
            std::fs::write(root.join(name), "zebraword").unwrap();
        }
        let grant = SearchGrant {
            files: Some(grant::FileScope {
                project_id: "p".to_string(),
                checkout: root.clone(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let list = || {
            ["kept.txt", "hard.txt", "soft.txt"]
                .map(|name| Place {
                    kind: grant::FILE_KIND.to_string(),
                    ..place(&format!("file:{name}?branch=main"), 1, None)
                })
                .to_vec()
        };
        let early = Readable::new(&grant, home.path(), &[], &outbox);
        assert!(early.refused_keys(&list()).await.is_empty());

        let replacement = home.path().join("next");
        std::fs::write(&replacement, "second").unwrap();
        std::fs::rename(&replacement, &credential).unwrap();
        for name in ["hard.txt", "soft.txt"] {
            std::fs::remove_file(root.join(name)).unwrap();
        }
        std::fs::hard_link(&credential, root.join("hard.txt")).unwrap();
        std::os::unix::fs::symlink(&credential, root.join("soft.txt")).unwrap();

        let mut places = list();
        let section = OutsideSection {
            places: list(),
            total: Counted::Exactly(3),
        };
        let section = Readable::new(&grant, home.path(), &[], &outbox)
            .check_output(&mut places, Some(section))
            .await
            .unwrap();
        assert_eq!(order(&places), ["file:kept.txt?branch=main"]);
        assert_eq!(order(&section.places), ["file:kept.txt?branch=main"]);
        assert_eq!(section.total, Counted::Exactly(1));
    }

    #[test]
    fn outside_kinds_follow_the_list_in_their_own_section() {
        let run_less = SearchGrant::default();
        let mut filters = SearchFilters::default();
        let section = split_outside_kinds(&mut filters, &run_less).unwrap();
        assert_eq!(filters.content_types, None);
        assert!(section.contains(&"help".to_string()));
        assert!(section.contains(&"skill".to_string()));
        assert!(
            !section.contains(&"file".to_string()),
            "a run-less caller's section holds no files"
        );

        let mut filters = SearchFilters {
            content_types: Some(vec!["help".to_string(), "skill".to_string()]),
            ..Default::default()
        };
        assert_eq!(split_outside_kinds(&mut filters, &run_less), None);
        assert_eq!(
            filters.content_types,
            Some(vec!["help".to_string(), "skill".to_string()])
        );

        let mut filters = SearchFilters {
            content_types: Some(vec!["issue".to_string(), "help".to_string()]),
            ..Default::default()
        };
        assert_eq!(
            split_outside_kinds(&mut filters, &run_less),
            Some(vec!["help".to_string()])
        );
        assert_eq!(filters.content_types, Some(vec!["issue".to_string()]));
    }

    #[test]
    fn a_table_yields_one_place_in_a_mixed_list_only() {
        let listed = |kinds: &[&str]| -> Vec<String> {
            let keys: Vec<(String, String)> = kinds
                .iter()
                .enumerate()
                .map(|(at, kind)| (format!("{kind}:{at}"), format!("/{at}")))
                .collect();
            let hits: Vec<(&str, &str, &str, f64, i64, u64)> = keys
                .iter()
                .zip(kinds)
                .enumerate()
                .map(|(at, ((key, tail), kind))| {
                    (key.as_str(), *kind, tail.as_str(), 100.0 - at as f64, 1, 0)
                })
                .collect();
            yield_tables(gathered_places(&hits, Tiers::default()), TABLE_YIELD)
                .iter()
                .map(|place| place.kind().to_string())
                .collect()
        };
        assert_eq!(
            listed(&["db_table", "help", "file"]),
            ["help", "db_table", "file"]
        );
        assert_eq!(
            listed(&["db_table", "db_table", "help"]),
            ["db_table", "help", "db_table"]
        );
        let grant = SearchGrant::default();
        let mut client = SearchFilters::default();
        assert!(split_outside_kinds(&mut client, &grant)
            .unwrap()
            .contains(&"db_table".to_string()));
        let of = |kinds: &[&str]| SearchFilters {
            content_types: Some(kinds.iter().map(|kind| kind.to_string()).collect()),
            ..Default::default()
        };
        assert!(mixes_tables(&of(&["help", "db_table"])));
        assert!(!mixes_tables(&of(&["db_table"])));
        assert!(!mixes_tables(&SearchFilters::default()));
    }

    fn gathered_places(hits: &[(&str, &str, &str, f64, i64, u64)], tiers: Tiers) -> Vec<Place> {
        ordered_places(hits, tiers, SearchOrder::Relevance)
    }

    pub(super) fn ordered_places(
        hits: &[(&str, &str, &str, f64, i64, u64)],
        tiers: Tiers,
        order: SearchOrder,
    ) -> Vec<Place> {
        let rows: HashMap<String, SearchDocumentMeta> = hits
            .iter()
            .map(|(key, kind, tail, _, created_at, _)| {
                let chat = *kind == "chat_turn";
                (
                    key.to_string(),
                    SearchDocumentMeta {
                        key: key.to_string(),
                        kind: kind.to_string(),
                        project_id: "p".to_string(),
                        issue: None,
                        thread_id: chat.then(|| "th".to_string()),
                        job_id: chat.then(|| "job".to_string()),
                        node: None,
                        turn: None,
                        role: String::new(),
                        title: String::new(),
                        uri_base: if chat { "thread" } else { "project" }.to_string(),
                        uri_tail: tail.to_string(),
                        authored_uri_tail: None,
                        created_at: *created_at,
                        parties: Vec::new(),
                    },
                )
            })
            .collect();
        let hits = hits
            .iter()
            .map(|(key, _, _, rank, created_at, matched)| {
                let mut hit = SearchIndexHit::transcript(
                    key.split_once(':').unwrap().1.to_string(),
                    "p".to_string(),
                    None,
                    None,
                    String::new(),
                    Excerpt::default(),
                    *rank,
                    *created_at,
                );
                hit.key = key.to_string();
                hit.matched = *matched;
                hit
            })
            .collect();
        let names = Names {
            projects: HashMap::from([("p".to_string(), "proj".to_string())]),
            threads: HashMap::from([("th".to_string(), cairn_uri::ThreadHome::top("general"))]),
        };
        places(hits, &rows, &names, tiers, &HashMap::new(), None, order)
    }

    pub(super) const FOUR: Tiers = Tiers {
        exact: 0,
        counted: 0b1111,
    };

    #[test]
    fn turnless_hits_of_one_thread_split_by_time() {
        let hour = 3_600;
        let places = gathered_places(
            &[
                ("issue:i", "issue", "/7", 1.0, 1_000, 0b0111),
                ("event:a1", "chat_turn", "/chat", 5.0, 1_000, 0b0011),
                ("event:a2", "chat_turn", "/chat", 5.0, 1_120, 0b0001),
                ("event:b1", "chat_turn", "/chat", 5.0, 1_000 + hour, 0b1100),
                ("event:b2", "chat_turn", "/chat", 5.0, 1_060 + hour, 0b1000),
            ],
            FOUR,
        );
        assert_eq!(
            order(&places),
            [
                "cairn://p/proj/7",
                "cairn://p/proj/t/general/chat",
                "cairn://p/proj/t/general/chat"
            ]
        );
        assert_eq!(places[1].span_time, Some((1_000 + hour, 1_060 + hour)));
        assert_eq!(places[2].span_time, Some((1_000, 1_120)));
        assert!(!same_place(&places[1], &places[2]));
        assert!(same_place(&places[2], &places[2].clone()));
    }

    #[test]
    fn an_artifact_counts_its_best_version_only() {
        let places = gathered_places(
            &[
                ("issue:i", "issue", "/7", 1.0, 100, 0b0011),
                (
                    "artifact:v1",
                    "artifact",
                    "/8/1/b/artifact",
                    3.0,
                    100,
                    0b0001,
                ),
                (
                    "artifact:v2",
                    "artifact",
                    "/8/1/b/artifact",
                    2.0,
                    200,
                    0b0010,
                ),
            ],
            FOUR,
        );
        assert_eq!(
            order(&places),
            ["cairn://p/proj/7", "cairn://p/proj/8/1/b/artifact"]
        );
        assert_eq!(places[1].matched, 0b0001);
        assert_eq!(places[1].matches, 2);
        assert_eq!(places[1].keys, ["artifact:v1"]);
    }

    #[test]
    fn an_artifact_keeps_the_version_holding_the_identifier() {
        let tiers = Tiers {
            exact: 0b1_0000,
            counted: 0b1111,
        };
        let places = gathered_places(
            &[
                ("issue:i", "issue", "/7", 5.0, 100, 0b0_0111),
                (
                    "artifact:v1",
                    "artifact",
                    "/8/1/b/artifact",
                    9.0,
                    100,
                    0b0_0011,
                ),
                (
                    "artifact:v2",
                    "artifact",
                    "/8/1/b/artifact",
                    1.0,
                    200,
                    0b1_0001,
                ),
            ],
            tiers,
        );
        assert_eq!(
            order(&places),
            ["cairn://p/proj/8/1/b/artifact", "cairn://p/proj/7"]
        );
        assert_eq!(places[0].matched, 0b1_0001);
    }

    #[tokio::test]
    async fn a_closed_duplicate_never_ranks_above_its_owner() {
        let owners = HashMap::from([
            ("dup".to_string(), "owner".to_string()),
            ("orphan".to_string(), "unmatched".to_string()),
        ]);
        let mut text = vec![
            place("dup", BOTH, None),
            place("orphan", BOTH, None),
            place("other", 0b01, None),
            place("owner", 0b01, None),
        ];
        owners_first(&mut text, &owners);
        assert_eq!(order(&text), ["owner", "dup", "orphan", "other"]);

        let text = vec![place("owner", 0b01, None), place("dup", 0b01, None)];
        let meaning = vec![place("dup", 0b01, None), place("near", 0, Some(9))];
        let mut fused = fuse(text, meaning, BOTH, BLENDED);
        assert_eq!(order(&fused)[0], "dup");
        owners_first(&mut fused, &owners);
        let at = |uri: &str| order(&fused).iter().position(|u| *u == uri).unwrap();
        assert_eq!(at("dup"), at("owner") + 1);

        let db = cairn_core_base::storage::migrated_test_db("search-duplicate-owners.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'w', 'P', 'p', '/tmp/p', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, resolution_generation,
                                created_at, updated_at)
               VALUES ('i-owner', 'p', 1, 'owner', 'backlog', 0, 1, 1),
                      ('i-dup', 'p', 2, 'dup', 'closed', 1, 2, 2),
                      ('i-reopened', 'p', 3, 'reopened', 'backlog', 2, 3, 3);
             INSERT INTO issue_duplicate_resolutions(issue_id, resolution_generation,
                                                     owner_issue_id, recorded_at)
               VALUES ('i-dup', 1, 'i-owner', 2), ('i-reopened', 1, 'i-owner', 3);",
        )
        .await
        .unwrap();
        let ids = ["i-owner", "i-dup", "i-reopened"].map(String::from);
        let read = cairn_core::internal::issues::duplicates::owners_of(&db, &ids)
            .await
            .unwrap();
        assert_eq!(
            read,
            HashMap::from([("i-dup".to_string(), "i-owner".to_string())])
        );
        let issue = |uri: &str, id: &str| {
            let mut place = place(uri, 0b01, None);
            place.issue_id = Some(id.to_string());
            place
        };
        let mut listed = vec![
            issue("cairn://p/p/3", "i-reopened"),
            issue("cairn://p/p/2", "i-dup"),
            issue("cairn://p/p/1", "i-owner"),
        ];
        let owners = duplicate_owners(&db, &listed).await;
        owners_first(&mut listed, &owners);
        assert_eq!(
            order(&listed),
            ["cairn://p/p/3", "cairn://p/p/1", "cairn://p/p/2"]
        );
    }

    fn place(uri: &str, matched: u64, turn: Option<i64>) -> Place {
        Place {
            uri: uri.to_string(),
            kind: if turn.is_some() { "chat_turn" } else { "issue" }.to_string(),
            created_at: 100,
            role: String::new(),
            turns: turn.map(|turn| (turn, turn)),
            span_time: None,
            matches: 1,
            title: String::new(),
            snippet: Excerpt::default(),
            rank: 1.0,
            matched,
            earlier_version: None,
            job_id: turn.map(|_| "j".to_string()),
            changed_on_branch: false,
            issue_id: None,
            keys: Vec::new(),
            position: 0,
        }
    }

    fn order(places: &[Place]) -> Vec<&str> {
        places.iter().map(|place| place.uri.as_str()).collect()
    }

    const BOTH: u64 = 0b11;

    #[test]
    fn a_place_holding_every_word_stays_above_a_meaning_only_hit() {
        let text = || vec![place("both", BOTH, None), place("one", 0b01, None)];
        let meaning = || vec![place("near", 0, Some(40)), place("one", 0b01, None)];
        assert_eq!(
            order(&fuse(text(), meaning(), BOTH, Fusion::CoverageFirst)),
            ["both", "one", "near"]
        );
        assert_eq!(fuse(text(), meaning(), BOTH, Fusion::Reciprocal).len(), 3);
        assert_eq!(
            order(&fuse(text(), Vec::new(), BOTH, Fusion::CoverageFirst)),
            ["both", "one"]
        );
    }

    #[test]
    fn overlapping_stretches_of_one_conversation_are_one_place() {
        let mut text = place("cairn://p/a/1/1/b/chat/turn/10", 0b01, Some(10));
        text.turns = Some((10, 12));
        let near = place("cairn://p/a/1/1/b/chat/turn/14", 0, Some(14));
        let far = place("cairn://p/a/1/1/b/chat/turn/30", 0, Some(30));
        assert!(same_place(&text, &near));
        assert!(!same_place(&text, &far));
        let mut other_job = near;
        other_job.job_id = Some("k".to_string());
        assert!(!same_place(&text, &other_job));
    }

    #[test]
    fn a_meaning_only_match_for_two_words_it_holds_neither_of_reaches_the_top_five() {
        let text = || {
            vec![
                place("leading-1", 0b01, None),
                place("searches-1", 0b10, None),
                place("leading-turn", 0b01, Some(3)),
                place("searches-turn", 0b10, Some(20)),
                place("leading-2", 0b01, None),
                place("searches-2", 0b10, None),
                place("leading-3", 0b01, None),
            ]
        };
        let meaning = || {
            vec![
                place("wanted", 0, Some(60)),
                place("searches-turn", 0b10, Some(20)),
                place("leading-turn", 0b01, Some(3)),
                place("unrelated-turn", 0, Some(90)),
            ]
        };
        let position = |rule| {
            order(&fuse(text(), meaning(), BOTH, rule))
                .iter()
                .position(|uri| *uri == "wanted")
                .unwrap()
        };
        assert!(position(BLENDED) < 5, "rank {}", position(BLENDED) + 1);
        assert!(position(Fusion::Reciprocal) < 5);
        assert_eq!(
            position(Fusion::CoverageTiers),
            7,
            "below all seven one-word places"
        );
    }

    #[test]
    fn every_decline_reads_as_one_lexical_only_line() {
        use cairn_embeddings::turns::Decline;
        let at = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_797_000_000);
        for decline in [
            Decline::Unconfigured,
            Decline::Paused { retry_at: at },
            Decline::Slow {
                bound: SEMANTIC_DEADLINE,
            },
            Decline::NotReady,
            Decline::Warming,
            Decline::NoVectors,
            Decline::NoMatch,
            Decline::Filtered,
            Decline::Exact,
            Decline::Failed,
        ] {
            let line = decline.line();
            assert!(
                line.starts_with("Lexical only: ") && line.ends_with('.'),
                "{line}"
            );
            assert!(!line.contains('\n'));
        }
        assert_eq!(
            Decline::Slow {
                bound: SEMANTIC_DEADLINE
            }
            .line(),
            "Lexical only: the query did not embed within 400 ms."
        );
    }

    #[test]
    fn an_address_names_its_kind_only_when_it_is_that_kinds_own() {
        for content_type in SearchContentType::ALL {
            let own = match content_type {
                SearchContentType::Issue => "cairn://p/c/40",
                SearchContentType::Comment => "cairn://p/c/40/comments/2",
                SearchContentType::PostComment => "cairn://posts/5/comments/2",
                SearchContentType::Artifact => "cairn://p/c/7/1/builder/plan",
                SearchContentType::Event => "cairn://p/c/7/1/builder/chat/turn/3",
                SearchContentType::Message => "cairn://p/c/messages/12",
                SearchContentType::Post => "cairn://posts/5",
                SearchContentType::Tenet => "cairn://p/c/tenets/12",
                SearchContentType::ThreadRow => "cairn://p/c/t/harness/db/notes/1",
                SearchContentType::Notice => "cairn://p/c/notices",
                SearchContentType::Request => "cairn://requests/12",
                SearchContentType::Question => "cairn://p/c/40/1/builder/questions/q-1",
                SearchContentType::Thread => "cairn://p/c/t/harness",
                SearchContentType::Help => "cairn://help?kind=issue",
                SearchContentType::File => "file:src/foo.rs?branch=main",
                SearchContentType::Skill => "cairn://skills/testing",
                SearchContentType::Agent => "cairn://agents/build",
                SearchContentType::Addon => "cairn://addons/inspect",
                SearchContentType::Workflow => "cairn://workflows/review",
                SearchContentType::Response => "cairn://responses/triage",
                SearchContentType::Route => "cairn://routes/inbox",
                SearchContentType::DbTable => "cairn://db?table=issues",
            };
            let kind = content_type.public_kind();
            assert!(address_names_kind(kind, own), "{kind} at {own}");
            if content_type != SearchContentType::Issue {
                assert!(!address_names_kind(kind, "cairn://p/c/40"), "{kind}");
            }
            assert!(!address_names_kind(kind, "cairn://p/c"), "{kind}");
        }
        assert!(address_names_kind(
            "chat_turn",
            "cairn://p/c/t/harness/chat/turn/317"
        ));
        assert!(address_names_kind("skill", "cairn://p/c/skills/testing"));
    }

    #[test]
    fn a_page_leads_each_hit_with_its_address_and_name() {
        let excerpt = |text: &str| Excerpt {
            text: text.to_string(),
            highlights: Vec::new(),
        };
        let hit = |uri: &str, kind: &str, title: &str, snippet: &str| Place {
            kind: kind.to_string(),
            title: title.to_string(),
            snippet: excerpt(snippet),
            ..place(uri, 0, None)
        };
        let mut turn = hit(
            "cairn://p/c/t/harness/chat/turn/317",
            "chat_turn",
            "assistant",
            "\u{2026} the quill was dry \u{2026}",
        );
        turn.turns = Some((317, 317));
        let places = [
            hit(
                "cairn://p/c/tenets/12",
                "tenet",
                "Docs describe the present system.",
                "Docs describe the present system. Why: a reader trusts what it reads \u{2026}",
            ),
            hit(
                "cairn://p/c/40",
                "issue",
                "Quill pens  leak",
                "Quill pens leak",
            ),
            turn,
            hit(
                "cairn://p/c/41",
                "comment",
                "User Comment",
                "the quill again",
            ),
            hit(
                "file:src/quill.rs?branch=main",
                "file",
                "src/quill.rs",
                "fn quill() \u{2026}",
            ),
        ];
        let time = format_time(100);
        let (body, ends) = render_places(
            &places,
            0,
            &["Ranked: all of quill, dry first.".to_string()],
            Some("unused on a page with hits"),
        );
        assert_eq!(
            body,
            format!(
                "1. cairn://p/c/tenets/12  Docs describe the present system. · {time}\n   \
                 Why: a reader trusts what it reads \u{2026}\n\
                 2. cairn://p/c/40  Quill pens leak · {time}\n\
                 3. cairn://p/c/t/harness/chat/turn/317 · {time}\n   \
                 \u{2026} the quill was dry \u{2026}\n\
                 4. cairn://p/c/41 · comment · {time}\n   the quill again\n\
                 5. file:src/quill.rs?branch=main · {time}\n   fn quill() \u{2026}\n\
                 \n\
                 Ranked: all of quill, dry first.\n"
            )
        );
        assert_eq!(ends, [2, 3, 5, 7, 9]);

        let long = "word ".repeat(60);
        let named = hit("cairn://p/c/42", "issue", &long, "");
        let head = place_head(&named);
        let name = head
            .strip_prefix("cairn://p/c/42  ")
            .and_then(|rest| rest.split(" · ").next())
            .unwrap();
        assert!(name.ends_with(" \u{2026}"), "{head}");
        assert!(name.chars().count() <= NAME_CHARS + 2, "{head}");

        let statement = format!("{}the quill clause", "word ".repeat(40));
        let past_cut = hit(
            "cairn://p/c/tenets/13",
            "tenet",
            &statement,
            "\u{2026} the quill clause",
        );
        assert_eq!(
            place_excerpt(&past_cut).as_deref(),
            Some("\u{2026} the quill clause")
        );
        let run = hit("cairn://p/c/43", "issue", "Run", "Runner startup failed");
        assert_eq!(
            place_excerpt(&run).as_deref(),
            Some("Runner startup failed")
        );
        let run = hit("cairn://p/c/43", "issue", "Run", "Run startup failed");
        assert_eq!(place_excerpt(&run).as_deref(), Some("startup failed"));

        let pr = hit(
            "cairn://p/c/7/1/builder/artifact",
            "artifact",
            "Widen search",
            "Widen search the quill body",
        );
        assert_eq!(
            place_head(&pr),
            format!("cairn://p/c/7/1/builder/artifact  Widen search · {time}")
        );
        assert_eq!(place_excerpt(&pr).as_deref(), Some("the quill body"));
        let report = hit("cairn://p/c/7/1/builder/artifact", "artifact", "build", "");
        assert_eq!(
            place_head(&report),
            format!("cairn://p/c/7/1/builder/artifact  build · {time}")
        );

        let (empty, _) = render_places(
            &[],
            0,
            &["Lexical only: no embedding model is configured.".to_string()],
            Some("Matching is lexical."),
        );
        assert_eq!(
            empty,
            "No hits.\n\nLexical only: no embedding model is configured.\n\nMatching is lexical.\n"
        );
    }

    #[test]
    fn an_uncounted_last_page_says_it_is_not_every_match() {
        assert!(uncounted_note(None, false, true, false)
            .is_some_and(|note| note.starts_with("More documents match")));
        assert!(uncounted_note(None, false, true, true)
            .is_some_and(|note| note.starts_with("Matching by meaning")));
        assert_eq!(uncounted_note(Some(4), false, true, false), None);
        assert_eq!(uncounted_note(None, true, true, false), None);
        assert_eq!(uncounted_note(None, false, false, true), None);
    }

    #[test]
    fn the_kind_help_lists_every_public_kind() {
        assert_eq!(
            cairn_common::contract::SEARCH_KIND_VALUES,
            format!("comma list of {}", kinds().join(", "))
        );
    }

    #[test]
    fn search_bounds_use_the_same_local_day_as_chat() {
        let clock = cairn_core::internal::clock::HostClock::fixed("America/Los_Angeles");
        let bounds = FilterArgs::parse_with_clock(
            &clock,
            [("since", "2026-12-02"), ("until", "2026-12-02")],
            "q=",
        )
        .unwrap();
        assert_eq!(
            (bounds.since, bounds.until),
            (Some(1_796_198_400), Some(1_796_284_799))
        );
    }
}
