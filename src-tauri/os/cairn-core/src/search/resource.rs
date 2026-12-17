//! The search resources: `cairn://search`, `cairn://p/P/search` and the
//! home-relative `cairn:~/search`.
//!
//! Both reads answer from one corpus, the search index and its metadata file.
//! `?q=` ranks documents lexically, and the semantic lane joins only on a bare
//! `&semantic`. `?sql=` runs one read-only statement over curated views of the
//! metadata, with index matches joined in through `hits()` ([`super::sql`]).
//!
//! No name is ever stored. Each request reads the live project keys and thread
//! names and joins them onto the stored URI tails, so a rename shows at once.

use std::collections::HashMap;
use std::time::Instant;

use cairn_common::contract::AuthoredSearch;
use cairn_common::query::QueryParam;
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
use crate::callback::types::McpCallbackRequest;
use crate::embeddings::turns::{elapsed_ms, Decline, ScoredTurn, SEMANTIC_DEADLINE};
use crate::models::{Excerpt, SearchContentType, SearchFilters};
use crate::orchestrator::Orchestrator;
use crate::resource_support::paging::{record_end, ReadLimits, RecordPage};
use cairn_core_base::storage::{LocalDb, RowExt};

/// Hits a ranked read returns by default, and at most.
const DEFAULT_HITS: usize = 20;
const MAX_HITS: usize = 100;

/// The filter grammar `?q=` and `hits()`'s second argument share.
pub(super) const FILTER_KEYS: &[&str] = &[
    "kind", "since", "until", "issue", "thread", "role", "in", "authored",
];

/// The deepest a model-facing ranked read pages: each page re-ranks from the
/// top, so the candidates it reads grow with `offset`. A read from code may
/// page as deep as it asks.
const MAX_RANKED_OFFSET: usize = 900;

const RANKED_KEYS: &[&str] = &[
    "q", "kind", "since", "until", "issue", "thread", "role", "in", "authored", "project",
    "offset", "limit", "semantic", "local",
];
const SQL_KEYS: &[&str] = &["sql", "offset", "limit", "project"];

/// The public kinds, each once, in the order of the content-type enumeration
/// they come from. The contract's `kind` help (`SEARCH_KIND_VALUES`) is held
/// to this list by `the_kind_help_lists_every_public_kind`.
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

/// Where one read searches. Every document in scope matches `project_ids`;
/// a thread or issue scope narrows that by one more term.
pub(super) struct Scope {
    /// `project cairn`, `thread cairn/harness`, `issue cairn/8026`, `the workspace`.
    pub label: String,
    /// The index's project restriction. A project or workspace scope includes
    /// the empty id, which holds workspace posts.
    pub project_ids: Vec<String>,
    /// The one project the scope sits in, `(id, key)`, when there is one.
    pub project: Option<(String, String)>,
    pub thread_id: Option<String>,
    /// `(issue id, number)`.
    pub issue: Option<(String, i64)>,
}

impl Scope {
    /// The project this search names, when it names one.
    pub(super) fn searched_project(&self) -> Option<&str> {
        self.project.as_ref().map(|(id, _)| id.as_str())
    }

    /// What kind of scope this is, as `search_reads.scope_kind` records it.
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

    /// The scope as a predicate over `search_documents` aliased `alias`. A
    /// thread or issue scope takes a document filed under it as its own or as
    /// one of its parties' (`search_document_parties`), each half seeking its
    /// index.
    pub(super) fn sql_predicate(&self, alias: &str) -> String {
        if let Some(thread_id) = &self.thread_id {
            let thread = sql_literal(thread_id);
            return format!(
                "{alias}.key IN (SELECT key FROM search_documents WHERE thread_id = {thread} \
                 UNION SELECT key FROM search_document_parties WHERE thread_id = {thread})"
            );
        }
        if let (Some((_, number)), Some((project_id, _))) = (&self.issue, &self.project) {
            let project = sql_literal(project_id);
            return format!(
                "{alias}.key IN (SELECT key FROM search_documents \
                 WHERE project_id = {project} AND issue = {number} \
                 UNION SELECT key FROM search_document_parties \
                 WHERE project_id = {project} AND issue = {number})"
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

/// A SQL string literal.
pub(super) fn sql_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// The live `{id -> name}` maps a stored URI tail is joined onto.
#[derive(Default)]
pub(super) struct Names {
    pub projects: HashMap<String, String>,
    pub threads: HashMap<String, cairn_uri::ThreadHome>,
}

impl Names {
    pub(super) async fn load(db: &LocalDb) -> Result<Self, String> {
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

    /// A metadata row's URI under today's names; `None` when its project or
    /// thread is gone.
    pub(super) fn uri(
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

/// Read one page of a search resource: hits for `q=`, rows for `sql=`, which
/// the read view continues in those records. `Err` carries a refusal or
/// failure, which the read batch renders as a failed segment.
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
    super::run(orch, request, place, params).await
}

pub(super) async fn local_page(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    params: &[QueryParam],
) -> Result<RecordPage, String> {
    let started = Instant::now();
    let grant = grant::for_caller(request)
        .with_file_scope(orch, request)
        .await;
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
                "{address} needs q=QUERY for ranked full-text search, or sql=SELECT ... for a \
                 read-only statement over documents, thread_rows and hits(); the affordance block \
                 describes both"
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
    match (query, sql) {
        (_, Some(sql)) => {
            super::sql::run(orch, request, &scope, &grant, sql, params, started).await
        }
        (Some(query), None) => {
            let scope_uri = match param(params, "project") {
                Some(key) if workspace => format!("{address}?project={}", key.trim()),
                _ => address.clone(),
            };
            ranked(
                orch, request, &scope, &scope_uri, &grant, query, params, limits, started,
            )
            .await
        }
        (None, None) => unreachable!("refused above"),
    }
}

fn param<'a>(params: &'a [QueryParam], key: &str) -> Option<&'a str> {
    params
        .iter()
        .find(|p| p.key == key)
        .map(|p| p.value.as_str())
}

/// `offset` (records to skip), 0 when absent. A model-facing read passes its
/// `max` and is refused past it with `why`; a read from code passes `None`
/// and may skip any number.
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

/// `limit` for a read made for `limits`; `None` is every record. A
/// model-facing read takes `default` when it names none and is refused past
/// `max`, naming the maximum, never quietly clamped. A read from code takes
/// every record unless it names a limit, which is then honored exactly.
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
    // The project step of every address (`address_lookup::PROJECT_BY_KEY`):
    // a key is canonicalized once, then fetched through the unique key.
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
                    project_ids: vec![id.clone()],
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
                        project_ids: vec![id.clone()],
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
                        project_ids: vec![id.clone()],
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

/// One filter set in the grammar `?q=` and `hits()` share.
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
}

impl FilterArgs {
    /// Parse `(key, value)` pairs; `context` names where they came from in a
    /// refusal (`q=`, `hits()`).
    pub(super) fn parse<'a>(
        pairs: impl IntoIterator<Item = (&'a str, &'a str)>,
        context: &str,
    ) -> Result<Self, String> {
        Self::parse_with_clock(crate::clock::host(), pairs, context)
    }

    fn parse_with_clock<'a>(
        clock: &crate::clock::HostClock,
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
                    args.since = Some(crate::clock::parse_time_bound(
                        clock, "since", value, false,
                    )?)
                }
                "until" => {
                    args.until = Some(crate::clock::parse_time_bound(clock, "until", value, true)?)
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
        Ok(args)
    }

    /// Whether these filters name thread-database content.
    pub(super) fn names_thread_rows(&self) -> bool {
        self.kinds
            .as_ref()
            .is_some_and(|kinds| kinds.iter().any(|kind| kind == grant::THREAD_ROW_KIND))
    }
}

/// The index filters for `args` inside `scope`, under `grant`.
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
        limit: None,
    })
}

/// `issue=` as a number in the scope's project, or as an issue URI.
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
            "issue={raw} needs one project in scope; give the issue's URI (cairn://p/PROJECT/{raw})"
        ));
    };
    issue_by_number(db, project_id, key, number).await
}

/// `thread=` as a name in the scope's project, or as a thread URI.
async fn resolve_thread_ref(db: &LocalDb, scope: &Scope, raw: &str) -> Result<String, String> {
    if raw.starts_with("cairn:") {
        let Some((project, home)) = parse_uri(raw).as_ref().and_then(cairn_uri::thread_root) else {
            return Err(format!(
                "thread='{raw}' is not a thread URI (cairn://p/PROJECT/NAME)"
            ));
        };
        let (id, key) = project_by_key(db, &project).await?;
        return thread_by_home(db, &id, &key, &home).await;
    }
    let Some((project_id, key)) = &scope.project else {
        return Err(format!(
            "thread={raw} needs one project in scope; give the thread's URI (cairn://p/PROJECT/{raw})"
        ));
    };
    // A bare name is a top-level thread's; a child is named by its URI.
    thread_by_home(db, project_id, key, &cairn_uri::ThreadHome::top(raw)).await
}

/// One rendered hit: a document, a stretch of one conversation's turns, or
/// an artifact across its versions.
#[derive(Clone)]
pub(super) struct Place {
    uri: String,
    kind: String,
    created_at: i64,
    role: String,
    turns: Option<(i64, i64)>,
    /// The first and last hit's time of a stretch whose hits carry no turn
    /// numbers: what tells two stretches of one thread's chat apart.
    span_time: Option<(i64, i64)>,
    matches: usize,
    /// The document's indexed title: a name for some kinds, a kind label for
    /// others (see [`hit_name`]).
    title: String,
    snippet: Excerpt,
    rank: f64,
    /// The query words the place holds (bit `i` is word `i` of the query's
    /// terms); a stretch holds every word any of its turns holds, an artifact
    /// the words of its best-ranked version.
    matched: u64,
    /// When the best match is in an artifact version older than its current
    /// one: that version's time.
    earlier_version: Option<i64>,
    /// The job a conversation's place belongs to: what tells two stretches
    /// of one conversation apart from stretches of two.
    job_id: Option<String>,
    /// A file hit whose path the caller's branch changed: the indexed text is
    /// the default branch's, not the caller's.
    changed_on_branch: bool,
    /// An issue's id, for an issue's place: what its duplicate closures are
    /// recorded under.
    issue_id: Option<String>,
    /// The source keys of the documents whose words the place counts: a
    /// stretch's hits, an artifact's chosen version, or the one document.
    keys: Vec<String>,
}

struct Member<'a> {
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
        }
    }

    /// One artifact's matching versions as one place: the best-ranked
    /// version's excerpt, rank and words, every version's match counted, and
    /// the current version's time, labelled with the matched version's when
    /// that one is older. `newest` is the newest version's time at the URI.
    ///
    /// Only the best version's words count: a plan revised ten times holds,
    /// across its versions, words no one version held, and the place shows
    /// that version's excerpt. The best is chosen as places are ordered
    /// (`tiers`, then relevance), so a version holding the query's identifier
    /// is never passed over for a more relevant one that only shares its words.
    fn versions(members: &[&Member<'_>], newest: Option<i64>, tiers: Tiers) -> Option<Self> {
        let best = members.iter().max_by(|a, b| {
            tiers
                .held(a.hit.matched)
                .cmp(&tiers.held(b.hit.matched))
                .then(a.hit.rank.total_cmp(&b.hit.rank))
        })?;
        let mut place = Self::of(best);
        place.matches = members.len();
        let newest = newest
            .into_iter()
            .chain(members.iter().map(|member| member.hit.created_at))
            .max();
        (place.created_at, place.earlier_version) = version_time(best.hit.created_at, newest);
        Some(place)
    }

    /// A stretch of one conversation: the peak hit's place and excerpt, the
    /// matches merged into it, and the turns it covers (or, when its hits are
    /// unnumbered, the time it covers).
    fn span(members: &[&Member<'_>]) -> Option<Self> {
        let peak = members
            .iter()
            .max_by(|a, b| a.hit.rank.total_cmp(&b.hit.rank))?;
        let accrued: f64 =
            members.iter().map(|member| member.hit.rank).sum::<f64>() - peak.hit.rank;
        let turns: Vec<i64> = members
            .iter()
            .filter_map(|member| member.row.turn)
            .collect();
        let mut place = Self::of(peak);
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

/// `members`, sorted by time, cut wherever consecutive hits are more than
/// [`SPAN_TIME_GAP`] apart: the stretches of a conversation with no turn
/// numbers.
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

/// A lexical search's places and the words it searched for.
pub(super) struct Lexical {
    places: Vec<Place>,
    terms: QueryTerms,
    /// Every document the query matched, past the depth it ranked to too.
    matched: usize,
    /// Whether the places come from every matching document: the ranking
    /// reached no depth cap, so their count is the read's whole total.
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

#[cfg(test)]
impl Lexical {
    /// Its places, in rank order, and the words it searched for.
    pub(super) fn into_parts(self) -> (Vec<Place>, QueryTerms) {
        (self.places, self.terms)
    }

    pub(super) fn uris(&self) -> impl Iterator<Item = &str> {
        self.places.iter().map(|place| place.uri.as_str())
    }

    /// Each place's address and when it was written, in rank order.
    pub(super) fn dated(&self) -> impl Iterator<Item = (&str, i64)> {
        self.places
            .iter()
            .map(|place| (place.uri.as_str(), place.created_at))
    }

    pub(super) fn terms(&self) -> &QueryTerms {
        &self.terms
    }

    /// Whether its places come from every matching document.
    pub(super) fn complete(&self) -> bool {
        self.complete
    }

    /// The note stating the matching rule for these places.
    pub(super) fn rule(&self) -> Option<String> {
        matching_rule(&self.terms, &self.places)
    }
}

/// The text lane: rank `query` lexically within `project_ids` (at the depth
/// `filters.limit` sets), the index's hits as places, each artifact with its
/// version provenance.
pub(super) async fn lexical(
    index: &SearchIndex,
    names: &Names,
    query: &str,
    filters: SearchFilters,
    project_ids: &[String],
) -> Result<Lexical, String> {
    let terms = index
        .query_terms_for_filters(query, &filters)
        .map_err(|error| format!("Search failed: {error}"))?;
    let authored = filters.authored;
    let depth = filters.limit;
    let matched = match depth {
        Some(_) => {
            index
                .search_keys(query, &filters, Some(project_ids), Some(1))
                .map_err(|error| format!("Search failed: {error}"))?
                .matched
        }
        None => 0,
    };
    let hits = index
        .search_in_projects(query, Some(filters), project_ids)
        .map_err(|error| format!("Search failed: {error}"))?;
    let (matched, complete) = match depth {
        Some(depth) => (matched, matched <= depth),
        None => (hits.len(), true),
    };
    let places = lexical_places(index, names, hits, &terms, authored).await?;
    Ok(Lexical {
        places,
        terms,
        matched,
        complete,
    })
}

async fn lexical_places(
    index: &SearchIndex,
    names: &Names,
    hits: Vec<SearchIndexHit>,
    terms: &QueryTerms,
    authored: Option<AuthoredSearch>,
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
    ))
}

/// The bits of a query's terms that order places before relevance: its
/// counted identifiers (`exact`), then its distinctive words (`counted`).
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

    /// A place's (identifiers held, distinctive words held).
    fn held(self, matched: u64) -> (u32, u32) {
        (
            (matched & self.exact).count_ones(),
            (matched & self.counted).count_ones(),
        )
    }
}

/// The matching rule a lexical read applied, as one note below its results:
/// with two or more distinctive words, whether some place holds all of them
/// (they rank first) or none does (the places holding most rank first); and
/// which words no document holds at all, which took no part. `None` when the
/// rule says nothing a reader would not assume.
fn matching_rule(terms: &QueryTerms, places: &[Place]) -> Option<String> {
    let counted = terms.counted_mask();
    let mut parts = Vec::new();
    if counted.count_ones() > 1 {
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

/// An artifact hit's time and provenance, the one rule both read paths use:
/// the current version's time, and the matched version's when it is older.
fn version_time(matched: i64, newest: Option<i64>) -> (i64, Option<i64>) {
    let current = newest.map_or(matched, |newest| newest.max(matched));
    (current, (matched < current).then_some(matched))
}

/// Index hits as places: one per document, except that a conversation's
/// adjacent turns (or, unnumbered, its hits within [`SPAN_TIME_GAP`] of each
/// other) merge into one stretch and an artifact's versions (each its own
/// document, all sharing its URI) merge into one hit. A hit whose metadata
/// row is missing (not yet drained) or whose project is gone has no address
/// and is dropped. `newest_versions` maps an artifact to its newest version's
/// time.
///
/// A place holding more of the query's identifiers (`tiers.exact`) ranks
/// first; then a place holding more of its distinctive words
/// (`tiers.counted`) ranks above one holding fewer, however often the fewer
/// repeat; relevance orders places that hold as many. A stretch counts every
/// word and identifier any of its members holds; an artifact counts its best
/// version's.
fn places(
    hits: Vec<SearchIndexHit>,
    rows: &HashMap<String, SearchDocumentMeta>,
    names: &Names,
    tiers: Tiers,
    newest_versions: &HashMap<DocumentAddress, i64>,
    authored: Option<AuthoredSearch>,
) -> Vec<Place> {
    let mut out = gathered(hits, rows, names, newest_versions, authored, tiers);
    out.sort_by(|a, b| {
        coverage_first(
            (tiers.held(a.matched), a.rank, a.created_at),
            (tiers.held(b.matched), b.rank, b.created_at),
        )
        .then(a.uri.cmp(&b.uri))
    });
    out
}

/// Index hits as places, unordered: see [`places`].
fn gathered(
    hits: Vec<SearchIndexHit>,
    rows: &HashMap<String, SearchDocumentMeta>,
    names: &Names,
    newest_versions: &HashMap<DocumentAddress, i64>,
    authored: Option<AuthoredSearch>,
    tiers: Tiers,
) -> Vec<Place> {
    let mut out = Vec::new();
    let mut conversations: HashMap<String, Vec<Member<'_>>> = HashMap::new();
    let mut artifacts: HashMap<String, Vec<Member<'_>>> = HashMap::new();
    for hit in hits {
        let Some(row) = rows.get(&hit.key) else {
            continue;
        };
        let Some(uri) = names.uri(row, authored) else {
            continue;
        };
        let member = Member { hit, row, uri };
        if row.kind == "artifact" {
            artifacts
                .entry(member.uri.clone())
                .or_default()
                .push(member);
        } else if row.kind == "chat_turn" {
            // A turned hit merges within its job by turn distance; a turnless
            // one within its conversation, which its URI names, by time.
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
        ));
    }
    for (conversation, mut members) in conversations {
        if conversation.starts_with("uri:") {
            members.sort_by_key(|member| member.hit.created_at);
            out.extend(
                stretches(&members)
                    .iter()
                    .filter_map(|stretch| Place::span(stretch)),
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
            out.extend(Place::span(&span));
        }
    }
    out
}

/// Each closed duplicate in `places` placed directly below the issue it was
/// closed into, when that issue is also among them and ranked lower: the
/// owner takes the duplicate's position. `owners` maps a duplicate's address
/// to its owner's. A duplicate whose owner is not among `places` keeps its
/// position, since its own read names the owner. This is the last ordering a
/// ranked read applies, after fusion, so plain and blended reads both obey it.
pub(super) fn owners_first(places: &mut Vec<Place>, owners: &HashMap<String, String>) {
    if owners.is_empty() {
        return;
    }
    // A chain (A closed into B, B into C) settles in at most one move per
    // link; the bound only guards a malformed map.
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

/// The closed duplicates among `places` whose owner is also among them, by
/// address: what [`owners_first`] reorders. A failed read leaves the order as
/// it is.
async fn duplicate_owners(db: &LocalDb, places: &[Place]) -> HashMap<String, String> {
    let uris: HashMap<&str, &str> = places
        .iter()
        .filter_map(|place| Some((place.issue_id.as_deref()?, place.uri.as_str())))
        .collect();
    if uris.len() < 2 {
        return HashMap::new();
    }
    let ids: Vec<String> = uris.keys().map(|id| id.to_string()).collect();
    match crate::issues::duplicates::owners_of(db, &ids).await {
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

/// The query words `text` holds, as the index's analyzer reads both: bit `i`
/// is word `i` of `terms`, a word is held in any of its one-word forms, and a
/// prefix word matches as a prefix.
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

/// The semantic lane's turns as places, best first: each turn the place the
/// text lane would give it, adjacent turns of one job merged the same way,
/// each holding the query words its excerpt holds. A turn whose event the
/// index has no row for has no address and is dropped, as a text hit would
/// be.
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
    let mut out = gathered(hits, &rows, names, &HashMap::new(), None, Tiers::of(terms));
    out.sort_by(|a, b| {
        b.rank
            .total_cmp(&a.rank)
            .then(b.created_at.cmp(&a.created_at))
            .then(a.uri.cmp(&b.uri))
    });
    out
}

/// The ranked read's order between two hits given as ((identifiers held,
/// distinctive words held), relevance, time): more identifiers first, then
/// more words, then relevance, then the newer.
fn coverage_first(a: ((u32, u32), f64, i64), b: ((u32, u32), f64, i64)) -> std::cmp::Ordering {
    b.0.cmp(&a.0).then(b.1.total_cmp(&a.1)).then(b.2.cmp(&a.2))
}

/// One issue a lexical search found: the query words it holds, how many of
/// the query's distinctive words that is, and the index's relevance, which
/// orders issues holding as many.
#[derive(Debug, Clone, PartialEq)]
pub struct IssueMatch {
    pub issue_id: String,
    /// Bit `i` is word `i` of [`IssueMatches::terms`].
    pub matched: u64,
    pub covered: u32,
    pub rank: f64,
    pub created_at: i64,
}

/// A lexical search's issues, in the ranked read's order, and the words it
/// searched for, each with how many documents hold it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct IssueMatches {
    pub matches: Vec<IssueMatch>,
    pub terms: QueryTerms,
}

impl IssueMatches {
    /// The bits of the words fewer than `share` of the indexed documents hold
    /// (and some document does). At the ranked read's own share this is its
    /// distinctive words.
    pub fn rare_mask(&self, share: f64) -> u64 {
        let ceiling = share * self.terms.num_docs as f64;
        self.terms
            .terms
            .iter()
            .enumerate()
            .filter(|(_, term)| term.doc_freq > 0 && (term.doc_freq as f64) < ceiling)
            .fold(0, |mask, (bit, _)| mask | 1 << bit)
    }
}

/// The issue documents of `project_ids` that a lexical search for `query`
/// finds, at most `depth` of them, ordered as `q=` orders places. `until`
/// bounds the documents' time and `exclude_keys` (source keys) leaves
/// documents out, both inside the index query, before its limit.
///
/// This is the index's own work and it is synchronous: an async caller runs it
/// off its runtime's workers.
pub fn issue_matches(
    index: &SearchIndex,
    query: &str,
    project_ids: &[String],
    until: Option<i64>,
    exclude_keys: Vec<String>,
    depth: usize,
) -> Result<IssueMatches, String> {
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

/// The most outside-the-database hits the section after the list shows.
/// The ranking evaluation's queries all want records, so this length is not
/// yet fitted to cases whose answer is a file, help page or definition; the
/// offline measurement (cairn/9032) reports how often such an answer lands
/// in the section's top 1, 3 and 5.
const SECTION_LENGTH: usize = 5;

/// The public kinds outside the database, in their enumeration's order.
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

/// Split `filters`' kinds into the list's and the section's. With no kinds
/// named, the list is records and the section every outside kind the grant
/// admits; with only outside kinds named, they are the list and there is no
/// section; with both, the records are the list and the named outside kinds
/// the section. Returns the section's internal content types.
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

/// The section's filters: the read's own, narrowed to `types`.
async fn filters_for_section(
    args: &FilterArgs,
    scope: &Scope,
    grant: &SearchGrant,
    db: &LocalDb,
    types: Vec<String>,
) -> Result<SearchFilters, String> {
    let mut filters = index_filters(db, scope, args, grant).await?;
    filters.content_types = Some(types);
    filters.limit = Some(SECTION_LENGTH);
    Ok(filters)
}

/// The documents outside the database that match a read, after its list.
struct OutsideSection {
    places: Vec<Place>,
    total: usize,
}

impl OutsideSection {
    fn render(&self) -> String {
        let scrubber = Scrubber::new();
        let mut out = format!(
            "\n\nAlso in files, help and the library ({} of {}); add kind={} to search only these:",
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

/// Rank the outside kinds on their own statistics, as an outside search,
/// held to what `read` serves this caller. `None` when nothing matches.
async fn outside_section(
    orch: &Orchestrator,
    grant: &SearchGrant,
    query: &str,
    filters: &SearchFilters,
    project_ids: &[String],
) -> Result<Option<OutsideSection>, String> {
    let index = &orch.db.search_index();
    let names = Names::load(&orch.db.local).await?;
    let found = lexical(index, &names, query, filters.clone(), project_ids).await?;
    let total = found.matched;
    let mut places = found.places;
    check_file_places(orch, grant, &mut places).await;
    places.truncate(SECTION_LENGTH);
    Ok((!places.is_empty()).then_some(OutsideSection { places, total }))
}

/// The path of a `file:PATH?branch=main` hit address.
fn file_hit_path(uri: &str) -> Option<&str> {
    let path = uri.strip_prefix("file:")?;
    Some(path.split_once('?').map_or(path, |(path, _)| path))
}

/// Hold file hits to what `read` serves this caller now: a path a read
/// predicate refuses (a deny entry added after it was indexed) is dropped,
/// and an idempotent delete of its document is queued; a path the caller's
/// branch changed is marked.
async fn check_file_places(orch: &Orchestrator, grant: &SearchGrant, places: &mut Vec<Place>) {
    let Some(files) = &grant.files else {
        places.retain(|place| place.kind != grant::FILE_KIND);
        return;
    };
    let key = |path: &str| format!("{}:{}:{path}", grant::FILE_KIND, files.project_id);
    let held: std::collections::HashSet<String> = places
        .iter()
        .filter(|place| place.kind == grant::FILE_KIND)
        .filter_map(|place| file_hit_path(&place.uri).map(key))
        .collect();
    let allowed = grant.drop_refused_files(orch, held).await;
    places.retain_mut(|place| {
        if place.kind != grant::FILE_KIND {
            return true;
        }
        let Some(path) = file_hit_path(&place.uri) else {
            return false;
        };
        if !allowed.contains(&key(path)) {
            return false;
        }
        place.changed_on_branch = files.changed.contains(path);
        true
    });
}

/// Whether two places are the same stretch of one conversation, or the same
/// document. Both lanes merge adjacent turns with the same rule but merge
/// different turns, so two stretches of one job are one place when their
/// ranges touch within the gap that built them. Unnumbered stretches of one
/// conversation share its URI, and are one place when their times touch
/// within [`SPAN_TIME_GAP`].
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

/// How a blended read orders the text lane's places together with the
/// semantic lane's. The lanes score in units that cannot be combined (word
/// coverage and a Tantivy score against a cosine), so every rule works from
/// coverage and positions. Which rule ships is measured, not assumed: the
/// evaluation scores each against the text ranking alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Fusion {
    /// Places holding every counted word first, in the text lane's order;
    /// then reciprocal rank over both lanes' positions for everything else.
    CoverageFirst,
    /// Coverage tiers, most words first, with reciprocal rank inside each.
    /// A place holding none of the words sits below every place holding
    /// one, so it cannot reach a meaning-only match: a comparison point.
    // The evaluation scores every candidate until the default is settled on
    // one (cairn/9031's Change C), which deletes the others.
    #[cfg_attr(not(test), allow(dead_code))]
    CoverageTiers,
    /// Reciprocal rank over both lanes' positions, nothing else.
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

/// The rule a blended read uses until the evaluation settles one.
pub(super) const BLENDED: Fusion = Fusion::CoverageFirst;

/// The text lane's places and the semantic lane's, in one order under
/// `rule`. A place both found keeps the text lane's row: its excerpt is the
/// passage that matched. With no semantic places the text order is returned
/// as it came. Ties fall to the better single position, then to the text
/// lane, then to the newer place and the address, so one corpus and one query
/// always give one order.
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
    started: Instant,
) -> Result<RecordPage, String> {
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
    // One place past the page says whether more follow; a read with no limit
    // wants every place. A search ranks at least as deep as it keeps, so its
    // later pages read from the record.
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
    // Records and documents outside the database are two rings, never one
    // list: the records rank as they always have, and the outside kinds
    // follow in their own section. Naming only outside kinds makes them the
    // list.
    let section_types = split_outside_kinds(&mut filters, grant);

    // Asking for files and finding none because of who is asking says so.
    let no_files = args
        .kinds
        .as_ref()
        .is_some_and(|kinds| kinds.iter().any(|kind| kind == grant::FILE_KIND))
        && grant.excludes(grant::FILE_KIND);

    let mut timing = SearchTiming::starting_at(started);
    filters.limit = candidate_limit(&filters, wanted, limits);
    // Blended: the semantic lane starts first, so its query embeds while the
    // text lane ranks, and one deadline from the read's start bounds it.
    let pending = match (semantic, semantic_applies(&filters)) {
        (true, true) => Some(
            SemanticLane {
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
            timing.decline = Some(Decline::Filtered);
            None
        }
        (false, _) => None,
    };
    let lexical_started = Instant::now();
    let names = Names::load(db).await?;
    let lexical = lexical(index, &names, query, filters.clone(), &scope.project_ids).await?;
    timing.lexical_ms = Some(elapsed_ms(lexical_started));
    let rule = matching_rule(&lexical.terms, &lexical.places);
    let complete = lexical.complete;
    // Whether the text lane found little enough that the web is asked too:
    // judged on the words, in either mode.
    let thin = super::thin::thin(
        &lexical.terms,
        lexical.places.iter().map(|place| place.matched),
    );
    let counted = lexical.terms.counted_mask();
    let mut places = match pending {
        None => lexical.places,
        // Nothing matched the words: the lane's relevance guard (see
        // `super::search_content_scoped`), which is silence, not a decline.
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
    let owners = duplicate_owners(db, &places).await;
    owners_first(&mut places, &owners);
    let lexical_only = timing.decline.filter(|_| semantic);
    let meaning_ranked = semantic && lexical_only.is_none();
    check_file_places(orch, grant, &mut places).await;
    // A meaning lane has no total, and a text lane that stopped at its depth
    // has not counted the places past it.
    let total = (complete && !meaning_ranked).then_some(places.len());
    // The section shows on the first page only; later pages page the list.
    // Authored search reads delivery evidence in conversations, so it has
    // no outside section.
    let section = match (offset, section_types) {
        (0, Some(types)) if args.authored.is_none() => {
            outside_section(
                orch,
                grant,
                query,
                &filters_for_section(&args, scope, grant, db, types).await?,
                &scope.project_ids,
            )
            .await?
        }
        _ => None,
    };
    let end = limit
        .map_or(places.len(), |limit| offset.saturating_add(limit))
        .min(places.len());
    let more = places.len() > end;
    let page = &places[offset.min(places.len())..end];
    let records = orch.search_records();
    let id = records.mint(&orch.db.local);
    // What the addresses do not say, below the results.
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
        (false, None) => {
            Some("Matching is lexical. Add &semantic to also match by meaning (about 1 s slower).")
        }
        (true, None) => None,
    };
    let (mut body, unit_ends) = render_places(page, offset, &notes, empty_hint);
    if let Some(section) = section {
        body.push_str(&section.render());
    }
    // Authored search asks about private delivery evidence, not the web.
    if let Some(reason) = thin.filter(|_| args.authored.is_none()) {
        match super::outbound::check(orch, request, scope, params, query).await {
            Ok(()) => {
                match super::web::run(orch, request, query, 0, 5, true, &mut timing.web).await {
                    Ok(reply) => {
                        if let Some(provider) = reply.provider {
                            let mut web_timing = SearchTiming::starting_at(started);
                            web_timing.web = timing.web.clone();
                            web_timing.web.call = timing.web.call.take();
                            super::run::record_web(orch, request, web_timing, reply.results);
                            body.push_str(&format!("\n\nNothing much here ({}). This query was sent to {provider}.\n{}\nAdd &local to keep a search local, or read cairn://search/web?q=… for more.", reason.description(), reply.page.body));
                        }
                    }
                    Err(error) => {
                        body.push_str(&format!(
                            "\n\n{error}. Read cairn://search/web?q=… to try again."
                        ));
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
                    body.push_str(&format!("\n\nWeb results were not fetched ({hint}). Read cairn://search/web?q=… to search the web explicitly."));
                }
            }
        }
    }
    let results: Vec<StoredResult> = places
        .iter()
        .take(STORED_DEPTH)
        .map(|place| StoredResult {
            uri: place.uri.clone(),
            kind: place.kind.clone(),
        })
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
                filters: canonical_filters(params, semantic),
                results,
                timing,
            },
        );
    } else {
        reads::record_call(orch.db.local.clone(), timing.web.call);
    }
    Ok(RecordPage {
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
    })
}

/// A ranked read's filters as a canonical, encoded query string, in
/// [`FILTER_KEYS`] order followed by any flags, such as `kind=post&semantic&local`.
/// Appended to the scope address it reads back as the same filters.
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

/// Said under a page that shows hits, has no further page and no total: the
/// header then states no count, so this note says the list is not every
/// match. With a further page, the header's `more follow` says it.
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

/// The page's text and the body line each hit ends on. The body starts with
/// the hits, numbered from `offset + 1`; `notes` (the matching rule, why a
/// blended read answered from text alone) follow them. An empty page says
/// so, then its notes and `empty_hint`.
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

/// A ranked place's first line after its number: [`row_head`] with the
/// facets only a live ranking knows.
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

/// A place's excerpt line, unless the row's name already says it: an excerpt
/// within the name as shown is left out, and one that opens with the shown
/// name followed by a word boundary (a tenet's body starts with its
/// statement) loses that opening. A name cut short is compared as shown, so
/// a match past the cut keeps its excerpt.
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

/// The kinds whose indexed title is the thing's own name: an issue's title, a
/// tenet's statement, a post's title, a message's sender and recipients, a
/// file's path, a help page's label, a definition's `name: description`, an
/// artifact's title (its type when it has none, which its `/artifact`
/// address does not say). Every other kind's title only labels the kind
/// (`User Comment`, a turn's event type).
const NAMED_KINDS: &[&str] = &[
    "issue", "tenet", "post", "message", "file", "help", "skill", "agent", "recipe", "workflow",
    "response", "route", "artifact",
];

/// The longest name a row shows, in characters, so the time after it stays
/// on screen.
const NAME_CHARS: usize = 130;

fn collapsed(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// A hit's name for its row: its title, when its kind's title is a name and
/// the address does not already say it (a file's path, a help page's id).
fn hit_name(kind: &str, title: &str, uri: &str) -> Option<Excerpt> {
    if !NAMED_KINDS.contains(&kind) {
        return None;
    }
    let title = collapsed(title);
    // An untitled post is indexed under the kind's own label. An artifact's
    // `/artifact` address never says its title, so a title that happens to
    // appear in it (`build` at `…/builder/artifact`) is still its name.
    if title.is_empty()
        || (kind == "post" && title == "Post")
        || (kind != "artifact" && uri.contains(&title))
    {
        return None;
    }
    let name = Excerpt::head(&title, NAME_CHARS);
    (!name.passage().is_empty()).then_some(name)
}

/// Whether `uri` addresses `kind`'s own resource, and so names the kind. The
/// index falls back to an issue's or project's address for a comment without
/// its number, a message without its own, and the like; such a row says its
/// kind.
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
        "thread_row" => matches!(at, R::ThreadDbRow | R::ThreadDbTable),
        "help" => at == R::Help,
        "skill" => matches!(at, R::Skill | R::ProjectSkill),
        "agent" => matches!(at, R::Agent | R::ProjectAgent),
        "recipe" => matches!(at, R::Recipe | R::ProjectRecipe),
        "workflow" => matches!(at, R::Workflow | R::ProjectWorkflow),
        "response" => matches!(at, R::Response | R::ProjectResponse),
        "route" => matches!(at, R::Route | R::ProjectRoute),
        _ => false,
    }
}

/// A hit's first line after its number, the one shape every search listing
/// shares: its address, its name when it has one the address does not say,
/// its kind only when the address does not name it, its time, and `facets`.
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
    head.push_str(" · ");
    head.push_str(&format_time(created_at));
    for facet in facets {
        head.push_str(" · ");
        head.push_str(facet);
    }
    head
}

/// Host-local, zone-labelled time for a document's `created_at`, which the
/// index stores in epoch seconds for every kind.
pub(super) fn format_time(created_at: i64) -> String {
    crate::clock::stamp(created_at).unwrap_or_else(|| created_at.to_string())
}

/// Redacts registered secrets from text search renders: every excerpt, body
/// and row crosses out of the corpus through here.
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
mod local_time_tests {
    use super::*;

    /// Three stored versions of one plan, the newest at 30.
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
        let places = places(hits, &rows, &names, Tiers::default(), &newest, None);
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

    /// Project A's issue 7 and project B's issue 7 store one relative URI for
    /// their builders' artifacts, as do two threads of A. Each artifact's
    /// provenance is its own, on the text path and the fused path alike.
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
            // B's newer artifact at the same relative URI does not count.
            ("quill", vec![(150, None, 2)]),
            // Only A's first version matches: labelled with A's own current.
            ("oldword", vec![(150, Some(100), 1)]),
            // Thread Y's newer artifact at the same relative URI does not count.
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

    /// A ranked read records one `search_reads` row, under its caller, with
    /// the phases it reached; when that write fails, the read still answers.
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
            crate::surface_testing::surface_ports(),
        )
        .build();
        orch.search_records().reserved(&db).await;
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

        // Blended, with no resident index (and, here, possibly no credential):
        // the text answer comes back as plain search gives it, with one note
        // below it saying it is text only and why.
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

        db.execute_batch("DROP TABLE search_reads").await.unwrap();
        let read = page(&orch, &request, &resource, &params).await.unwrap();
        assert!(read.body.contains("cairn://p/a/7"), "{}", read.body);
    }

    /// No kind named: records are the list and every outside kind the grant
    /// admits is the section. Only outside kinds named: they are the list.
    /// Both: the records are the list, the named outside kinds the section.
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

    /// Hits and metadata rows for `places`: `(key, kind, uri_tail, rank,
    /// created_at, matched)`; a `chat_turn` is unnumbered chat of thread `th`.
    fn gathered_places(hits: &[(&str, &str, &str, f64, i64, u64)], tiers: Tiers) -> Vec<Place> {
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
        places(hits, &rows, &names, tiers, &HashMap::new(), None)
    }

    /// Four distinctive words, bits 0 to 3.
    const FOUR: Tiers = Tiers {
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
                "cairn://p/proj/general/chat",
                "cairn://p/proj/general/chat"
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
        // Bit 4 is an identifier; the exact version is the less relevant one.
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

        // After fusion too: the meaning lane lifts the duplicate, not its owner.
        let text = vec![place("owner", 0b01, None), place("dup", 0b01, None)];
        let meaning = vec![place("dup", 0b01, None), place("near", 0, Some(9))];
        let mut fused = fuse(text, meaning, BOTH, BLENDED);
        assert_eq!(order(&fused)[0], "dup");
        owners_first(&mut fused, &owners);
        let at = |uri: &str| order(&fused).iter().position(|u| *u == uri).unwrap();
        assert_eq!(at("dup"), at("owner") + 1);

        // Only a closure that still stands is read.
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
        let read = crate::issues::duplicates::owners_of(&db, &ids)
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

    /// A place for the fusion tests: `matched` is its query words (bit per
    /// word), `turn` makes it one turn of job `j`.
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
        }
    }

    fn order(places: &[Place]) -> Vec<&str> {
        places.iter().map(|place| place.uri.as_str()).collect()
    }

    /// Two words, bits 0 and 1.
    const BOTH: u64 = 0b11;

    #[test]
    fn a_place_holding_every_word_stays_above_a_meaning_only_hit() {
        let text = || vec![place("both", BOTH, None), place("one", 0b01, None)];
        let meaning = || vec![place("near", 0, Some(40)), place("one", 0b01, None)];
        assert_eq!(
            order(&fuse(text(), meaning(), BOTH, Fusion::CoverageFirst)),
            ["both", "one", "near"]
        );
        // A place both lanes found is one place, and keeps the text row.
        assert_eq!(fuse(text(), meaning(), BOTH, Fusion::Reciprocal).len(), 3);
        // With nothing from the meaning lane the text order is untouched.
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

    /// The operator's specimen: a two-word query whose wanted place holds
    /// neither word, among places that each hold one (some of them turns the
    /// meaning lane also finds). Blended, the wanted place is in the top
    /// five; ranked by coverage tiers it falls below every one-word place,
    /// which is why that rule is only a comparison.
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
        use crate::embeddings::turns::Decline;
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

    /// Every searchable kind's own address names it; the issue or project
    /// address the index falls back to does not, except an issue's own.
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
                SearchContentType::ThreadRow => "cairn://p/c/harness/db/notes/1",
                SearchContentType::Help => "cairn://help?kind=issue",
                SearchContentType::File => "file:src/foo.rs?branch=main",
                SearchContentType::Skill => "cairn://skills/testing",
                SearchContentType::Agent => "cairn://agents/build",
                SearchContentType::Recipe => "cairn://recipes/build",
                SearchContentType::Workflow => "cairn://workflows/review",
                SearchContentType::Response => "cairn://responses/triage",
                SearchContentType::Route => "cairn://routes/inbox",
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
            "cairn://p/c/harness/chat/turn/317"
        ));
        assert!(address_names_kind("skill", "cairn://p/c/skills/testing"));
    }

    /// The rendered page: hits first, each led by its address and its name
    /// when it has one; the kind only on an address that does not name it;
    /// an excerpt the name already says left out; notes after the hits.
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
            "cairn://p/c/harness/chat/turn/317",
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
                 3. cairn://p/c/harness/chat/turn/317 · {time}\n   \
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

        // A match past a long name's cut keeps its excerpt: the reader never
        // saw that part of the name.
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
        // A leading name is stripped only at a word boundary.
        let run = hit("cairn://p/c/43", "issue", "Run", "Runner startup failed");
        assert_eq!(
            place_excerpt(&run).as_deref(),
            Some("Runner startup failed")
        );
        let run = hit("cairn://p/c/43", "issue", "Run", "Run startup failed");
        assert_eq!(place_excerpt(&run).as_deref(), Some("startup failed"));

        // An artifact is named by its title, and a `{title, body}` body that
        // opens with that title does not repeat it.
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
        // A title the address happens to contain still names the artifact.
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

    /// A last page with no total says the list is not every match: a text
    /// ranking cut at its depth whose places fit on one page, and any page
    /// ranked by meaning. A counted page, a page with a continuation, and an
    /// empty page say nothing.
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
        let clock = crate::clock::HostClock::fixed("America/Los_Angeles");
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
