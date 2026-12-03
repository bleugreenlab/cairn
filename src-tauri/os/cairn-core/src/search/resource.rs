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

use cairn_common::query::QueryParam;
use cairn_db::storage::{SearchDocumentMeta, SearchIndexHit};
use cairn_db::turso::Value;
use cairn_uri::{build_project_uri, build_thread_uri, parse_uri, CairnResource, NodeAddress};

use super::grant::{self, SearchGrant};
use super::{candidate_limit, merge_adjacent_turns, SemanticLane, SPAN_ACCRUAL};
use crate::mcp::types::McpCallbackRequest;
use crate::models::{SearchContentType, SearchFilters, SearchResult};
use crate::orchestrator::Orchestrator;
use crate::resources::paging::{record_end, ReadLimits, RecordPage};
use crate::storage::{LocalDb, RowExt};

/// Hits a ranked read returns by default, and at most.
const DEFAULT_HITS: usize = 20;
const MAX_HITS: usize = 100;

/// The filter grammar `?q=` and `hits()`'s second argument share.
pub(super) const FILTER_KEYS: &[&str] =
    &["kind", "since", "until", "issue", "thread", "role", "in"];

/// The deepest a model-facing ranked read pages: each page re-ranks from the
/// top, so the candidates it reads grow with `offset`. A read from code may
/// page as deep as it asks.
const MAX_RANKED_OFFSET: usize = 900;

const RANKED_KEYS: &[&str] = &[
    "q", "kind", "since", "until", "issue", "thread", "role", "in", "project", "offset", "limit",
    "semantic",
];
const SQL_KEYS: &[&str] = &["sql", "offset", "limit", "project"];

/// The public kinds, in the order the contract lists them.
pub(super) const KINDS: &[&str] = &[
    "issue",
    "comment",
    "artifact",
    "message",
    "chat_turn",
    "post",
    "tenet",
    "thread_row",
];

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
    /// The scope as a predicate over `search_documents` aliased `alias`.
    pub(super) fn sql_predicate(&self, alias: &str) -> String {
        if let Some(thread_id) = &self.thread_id {
            return format!("{alias}.thread_id = {}", sql_literal(thread_id));
        }
        if let (Some((_, number)), Some((project_id, _))) = (&self.issue, &self.project) {
            return format!(
                "{alias}.project_id = {} AND {alias}.issue = {number}",
                sql_literal(project_id)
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
    pub threads: HashMap<String, String>,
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
            .query_all("SELECT id, name FROM threads", (), |row| {
                Ok((row.text(0)?, row.text(1)?))
            })
            .await
            .map_err(|error| format!("Failed to read thread names: {error}"))?;
        Ok(Self {
            projects: projects.into_iter().collect(),
            threads: threads.into_iter().collect(),
        })
    }

    /// A metadata row's URI under today's names; `None` when its project or
    /// thread is gone.
    pub(super) fn uri(&self, row: &SearchDocumentMeta) -> Option<String> {
        match row.uri_base.as_str() {
            "absolute" => Some(row.uri_tail.clone()),
            "thread" => {
                let project = self.projects.get(&row.project_id)?;
                let thread = self.threads.get(row.thread_id.as_ref()?)?;
                Some(format!(
                    "{}{}",
                    build_thread_uri(project, thread),
                    row.uri_tail
                ))
            }
            _ => {
                let project = self.projects.get(&row.project_id)?;
                Some(format!("{}{}", build_project_uri(project), row.uri_tail))
            }
        }
    }
}

/// Read one page of a search resource: hits for `q=`, rows for `sql=`, which
/// the read view continues in those records. `Err` carries a refusal or
/// failure, which the read batch renders as a failed segment.
pub(crate) async fn page(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    params: &[QueryParam],
) -> Result<RecordPage, String> {
    let started = Instant::now();
    let grant = grant::for_caller(request);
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
            super::sql::run(orch, request, &scope, &grant, sql, params, limits, started).await
        }
        (Some(query), None) => ranked(orch, &scope, &grant, query, params, limits, started).await,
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

async fn project_by_key(db: &LocalDb, key: &str) -> Result<(String, String), String> {
    let rows = db
        .query_all(
            "SELECT id, key FROM projects WHERE LOWER(key) = LOWER(?1) LIMIT 1",
            vec![Value::Text(key.to_string())],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("Failed to resolve project '{key}': {error}"))?;
    rows.into_iter()
        .next()
        .ok_or_else(|| format!("Project '{key}' not found"))
}

async fn thread_by_name(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    name: &str,
) -> Result<String, String> {
    let rows = db
        .query_all(
            "SELECT id FROM threads WHERE project_id = ?1 AND name = ?2 LIMIT 1",
            vec![
                Value::Text(project_id.to_string()),
                Value::Text(name.to_string()),
            ],
            |row| row.text(0),
        )
        .await
        .map_err(|error| format!("Failed to resolve thread '{name}': {error}"))?;
    rows.into_iter()
        .next()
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
                let mut project_ids = crate::navigation::project_authority(db)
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
                NodeAddress::Thread { name } => {
                    let thread_id = thread_by_name(db, &id, &key, name).await?;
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
}

impl FilterArgs {
    /// Parse `(key, value)` pairs; `context` names where they came from in a
    /// refusal (`q=`, `hits()`).
    pub(super) fn parse<'a>(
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
                    if let Some(unknown) = kinds.iter().find(|kind| !KINDS.contains(&kind.as_str()))
                    {
                        return Err(format!(
                            "Unknown kind '{unknown}' in {context}; kinds are {}",
                            KINDS.join(", ")
                        ));
                    }
                    args.kinds = Some(kinds);
                }
                "since" => args.since = Some(parse_time("since", value, false)?),
                "until" => args.until = Some(parse_time("until", value, true)?),
                "issue" => args.issue = Some(value.to_string()),
                "thread" => args.thread = Some(value.to_string()),
                "role" => args.role = Some(value.to_string()),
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
        Ok(args)
    }

    /// Whether these filters name thread-database content.
    pub(super) fn names_thread_rows(&self) -> bool {
        self.kinds
            .as_ref()
            .is_some_and(|kinds| kinds.iter().any(|kind| kind == grant::THREAD_ROW_KIND))
    }
}

/// `since`/`until` as epoch seconds: epoch seconds (or milliseconds), a
/// `YYYY-MM-DD` date (its start, or its end for `until`), or RFC 3339.
fn parse_time(key: &str, raw: &str, end_of_day: bool) -> Result<i64, String> {
    if let Ok(value) = raw.parse::<i64>() {
        return Ok(if value > 1_000_000_000_000 {
            value / 1000
        } else {
            value
        });
    }
    if let Ok(time) = chrono::DateTime::parse_from_rfc3339(raw) {
        return Ok(time.timestamp());
    }
    if let Ok(date) = chrono::NaiveDate::parse_from_str(raw, "%Y-%m-%d") {
        let time = if end_of_day {
            date.and_hms_opt(23, 59, 59)
        } else {
            date.and_hms_opt(0, 0, 0)
        };
        if let Some(time) = time {
            return Ok(time.and_utc().timestamp());
        }
    }
    Err(format!(
        "Invalid {key} '{raw}': give epoch seconds, a YYYY-MM-DD date, or an RFC 3339 time"
    ))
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
        since: args.since,
        until: args.until,
        exclude_content_types: grant.excluded_content_types(),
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
        let Some(CairnResource::Thread { project, name, .. }) = parse_uri(raw) else {
            return Err(format!(
                "thread='{raw}' is not a thread URI (cairn://p/PROJECT/NAME)"
            ));
        };
        let (id, key) = project_by_key(db, &project).await?;
        return thread_by_name(db, &id, &key, &name).await;
    }
    let Some((project_id, key)) = &scope.project else {
        return Err(format!(
            "thread={raw} needs one project in scope; give the thread's URI (cairn://p/PROJECT/{raw})"
        ));
    };
    thread_by_name(db, project_id, key, raw).await
}

/// One rendered hit: a document, or a stretch of one conversation's turns.
struct Place {
    uri: String,
    kind: String,
    created_at: i64,
    role: String,
    turns: Option<(i64, i64)>,
    matches: usize,
    snippet: String,
    rank: f64,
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
            matches: 1,
            snippet: member.hit.snippet.clone(),
            rank: member.hit.rank,
        }
    }

    /// A stretch of one conversation: the peak hit's place and excerpt, the
    /// matches merged into it, and the turns it covers.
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
        place.rank = peak.hit.rank + SPAN_ACCRUAL * accrued;
        if turns.len() == members.len() {
            place.turns = turns.iter().min().copied().zip(turns.iter().max().copied());
        }
        Some(place)
    }
}

/// Index hits as places: one per document, except that a conversation's
/// adjacent turns merge into one stretch. A hit whose metadata row is missing
/// (not yet drained) or whose project is gone has no address and is dropped.
fn places(
    hits: Vec<SearchIndexHit>,
    rows: &HashMap<String, SearchDocumentMeta>,
    names: &Names,
) -> Vec<Place> {
    let mut out = Vec::new();
    let mut conversations: HashMap<String, Vec<Member<'_>>> = HashMap::new();
    for hit in hits {
        let Some(row) = rows.get(&hit.key) else {
            continue;
        };
        let Some(uri) = names.uri(row) else {
            continue;
        };
        let member = Member { hit, row, uri };
        if row.kind == "chat_turn" {
            // A turned hit merges within its job; a turnless one is its whole
            // conversation, which its URI names.
            let conversation = match (&row.job_id, row.turn) {
                (Some(job_id), Some(_)) => format!("job:{job_id}"),
                _ => format!("uri:{}", member.uri),
            };
            conversations.entry(conversation).or_default().push(member);
        } else {
            out.push(Place::of(&member));
        }
    }
    for (conversation, mut members) in conversations {
        if conversation.starts_with("uri:") {
            out.extend(Place::span(&members.iter().collect::<Vec<_>>()));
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
    out.sort_by(|a, b| {
        b.rank
            .total_cmp(&a.rank)
            .then(b.created_at.cmp(&a.created_at))
            .then(a.uri.cmp(&b.uri))
    });
    out
}

fn semantic_place(result: SearchResult) -> Place {
    Place {
        uri: result.uri,
        kind: result.content_type.public_kind().to_string(),
        created_at: result.created_at,
        role: String::new(),
        turns: result
            .turn_start
            .zip(result.turn_end)
            .map(|(start, end)| (i64::from(start), i64::from(end))),
        matches: result.hit_count,
        snippet: result.snippet,
        rank: result.rank,
    }
}

async fn ranked(
    orch: &Orchestrator,
    scope: &Scope,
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
    // wants every place.
    let wanted = limit.map(|limit| offset.saturating_add(limit).saturating_add(1));
    let semantic = params.iter().any(|p| p.key == "semantic");
    let args = FilterArgs::parse(
        params
            .iter()
            .filter(|p| FILTER_KEYS.contains(&p.key.as_str()))
            .map(|p| (p.key.as_str(), p.value.as_str())),
        "q=",
    )?;
    let db = &orch.db.local;
    let index = &orch.db.search_index;
    let mut filters = index_filters(db, scope, &args, grant).await?;

    let places = if semantic {
        filters.limit = wanted;
        let embedder = orch.embedder();
        let results = super::search_content_scoped(
            db,
            index,
            query,
            Some(filters),
            limits,
            Some(SemanticLane {
                search: orch.semantic_search(),
                embedder: embedder.as_ref(),
                vectors: db,
            }),
            Some(&scope.project_ids),
        )
        .await?;
        results.into_iter().map(semantic_place).collect()
    } else {
        filters.limit = candidate_limit(&filters, wanted, limits);
        let hits = index
            .search_in_projects(query, Some(filters), &scope.project_ids)
            .map_err(|error| format!("Search failed: {error}"))?;
        let keys: Vec<String> = hits.iter().map(|hit| hit.key.clone()).collect();
        let rows = index
            .document_metadata(&keys)
            .await
            .map_err(|error| format!("Search metadata lookup failed: {error}"))?;
        let names = Names::load(db).await?;
        places(hits, &rows, &names)
    };
    let end = limit
        .map_or(places.len(), |limit| offset.saturating_add(limit))
        .min(places.len());
    let more = places.len() > end;
    let page = &places[offset.min(places.len())..end];
    let (body, unit_ends) = render_places(query, scope, page, offset, semantic, started);
    Ok(RecordPage {
        body,
        noun: "hits",
        offset,
        limit,
        shown: page.len(),
        total: None,
        more,
        prelude_lines: None,
        unit_ends: Some(unit_ends),
    })
}

/// The page's text, numbered from `offset + 1`, and the body line each hit
/// ends on.
fn render_places(
    query: &str,
    scope: &Scope,
    places: &[Place],
    offset: usize,
    semantic: bool,
    started: Instant,
) -> (String, Vec<usize>) {
    let scrubber = Scrubber::new();
    let mut out = format!(
        "{} hit{} for \"{query}\" in {} · {} ms{}",
        places.len(),
        if places.len() == 1 { "" } else { "s" },
        scope.label,
        started.elapsed().as_millis(),
        if semantic { " · semantic" } else { "" }
    );
    let mut unit_ends = Vec::with_capacity(places.len());
    for (index, place) in places.iter().enumerate() {
        let index = offset + index;
        let mut facets = vec![place.kind.clone(), format_time(place.created_at)];
        if !place.role.is_empty() {
            facets.push(place.role.clone());
        }
        match place.turns {
            Some((start, end)) if start == end => facets.push(format!("turn {start}")),
            Some((start, end)) => facets.push(format!("turns {start}\u{2013}{end}")),
            None => {}
        }
        let mut header = format!("\n{}. {}   {}", index + 1, place.uri, facets.join(" · "));
        if place.matches > 1 {
            header.push_str(&format!(" ({} matches)", place.matches));
        }
        out.push_str(&header);
        let snippet = place
            .snippet
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        if !snippet.is_empty() {
            out.push_str("\n   ");
            out.push_str(&scrubber.scrub(&snippet));
        }
        unit_ends.push(record_end(&out));
    }
    if places.is_empty() && !semantic {
        out.push_str(
            "\n\nMatching is lexical. Add &semantic to also match by meaning (about 1 s slower).",
        );
    }
    out.push('\n');
    (out, unit_ends)
}

/// `YYYY-MM-DD HH:MM` (UTC) for a timestamp in seconds or milliseconds.
pub(super) fn format_time(created_at: i64) -> String {
    let seconds = if created_at > 1_000_000_000_000 {
        created_at / 1000
    } else {
        created_at
    };
    chrono::DateTime::from_timestamp(seconds, 0)
        .map(|time| time.format("%Y-%m-%d %H:%M").to_string())
        .unwrap_or_else(|| created_at.to_string())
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
