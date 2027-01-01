use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_common::contract::AuthoredSearch;
use cairn_common::query::QueryParam;
use cairn_db::turso::Value;

use super::grant::{self, SearchGrant};
use super::resource::{
    index_filters, parse_limit, parse_offset, sql_literal, FilterArgs, Names, Scope, Scrubber,
};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::SearchOrder;
use cairn_core_base::resource_support::paging::{record_end, ReadLimits, RecordPage};
use cairn_core_base::resource_support::sql_rows::coerce_for_column;
use cairn_core_base::resource_support::sql_rows::load_shape;
use cairn_core_base::resource_support::sql_rows::pk_segment;
use cairn_core_base::resource_support::{
    search_sql,
    search_sql::{rewrite, Plan},
};
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::storage::census::quote_identifier;

pub(super) const HITS_CAP: usize = 1000;

const DEFAULT_ROWS: usize = 50;
const MAX_ROWS: usize = 200;
const MAX_SQL_OFFSET: usize = 100_000;

pub(crate) const SEARCH_SQL_READ_BOUND: Duration = Duration::from_secs(5);

const SENTINEL: char = '\u{E000}';

fn plan(sql: &str, grant: &SearchGrant, limits: ReadLimits) -> Result<Plan, String> {
    search_sql::plan(sql, grant.excludes(grant::THREAD_ROW_KIND), limits)
}

fn view_ctes(
    scope: &Scope,
    names: &Names,
    grant: &SearchGrant,
    hits: &[String],
    hit_queries: &[SnippetQuery<'_>],
) -> String {
    let json = |map: &HashMap<String, String>| {
        let ordered: BTreeMap<&String, &String> = map.iter().collect();
        serde_json::to_string(&ordered).unwrap_or_else(|_| "{}".to_string())
    };
    let scope_predicate = scope.sql_predicate("d");
    let project = "CASE WHEN d.project_id = '' THEN NULL ELSE n.p ->> d.project_id END";
    let thread = "n.t ->> d.thread_id";
    let uri = |tail: &str| {
        format!(
            "CASE d.uri_base WHEN 'absolute' THEN {tail} \
             WHEN 'thread' THEN 'cairn://p/' || ({project}) || (n.r ->> d.thread_id) || ({tail}) \
             ELSE 'cairn://p/' || ({project}) || ({tail}) END"
        )
    };
    let excludes_rows = grant.excludes(grant::THREAD_ROW_KIND);
    let authored_keys = hit_queries
        .iter()
        .enumerate()
        .filter(|(_, query)| query.authored.is_some())
        .map(|(index, _)| format!("SELECT key FROM __hits_{}", index + 1))
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    let (authored_exception, document_uri) = if authored_keys.is_empty() {
        (String::new(), uri("d.uri_tail"))
    } else {
        let matched = format!("d.key IN ({authored_keys})");
        (
            format!(" OR {matched}"),
            uri(&format!(
                "CASE WHEN d.authored_uri_tail IS NOT NULL AND {matched} \
                 THEN d.authored_uri_tail ELSE d.uri_tail END"
            )),
        )
    };
    let threads = |render: fn(&cairn_uri::ThreadHome) -> String| {
        let rendered = names
            .threads
            .iter()
            .map(|(id, home)| (id.clone(), render(home)))
            .collect();
        sql_literal(&json(&rendered))
    };
    let mut ctes = vec![
        format!(
            "__names(p, t, r) AS (SELECT {}, {}, {})",
            sql_literal(&json(&names.projects)),
            threads(cairn_uri::ThreadHome::path),
            threads(cairn_uri::thread_address_tail)
        ),
        format!(
            "documents AS (SELECT d.key AS key, {document_uri} AS uri, d.kind AS kind, {project} AS project, \
             d.issue AS issue, d.node AS node, d.turn AS turn, {thread} AS thread, d.role AS role, \
             d.title AS title, char(57344) || 'b:' || d.key AS body, d.created_at AS created_at \
             FROM search_documents d, __names n WHERE {scope_predicate}{} \
             AND (d.kind <> 'chat_turn' OR d.title <> ''{authored_exception}))",
            grant.sql_predicate("d", scope.searched_project())
        ),
    ];
    if !excludes_rows {
        ctes.push(format!(
            "thread_rows AS (SELECT d.key AS key, {} AS uri, {thread} AS thread, \
             d.title AS table_name, substr(d.key, 14 + length(d.thread_id) + length(d.title)) AS row_key, \
             char(57344) || 'r:' || d.key AS row, d.created_at AS created_at \
             FROM search_documents d, __names n WHERE d.kind = 'thread_row' AND {scope_predicate})",
            uri("d.uri_tail")
        ));
    }
    ctes.extend(hits.iter().cloned());
    ctes.join(",\n")
}

fn hits_cte(number: usize, hits: &[(String, f64)]) -> String {
    let json = serde_json::to_string(hits).unwrap_or_else(|_| "[]".to_string());
    format!(
        "__hits_{number}(key, rank, snippet) AS (SELECT json_extract(value, '$[0]'), \
         json_extract(value, '$[1]'), char(57344) || 's{number}:' || json_extract(value, '$[0]') \
         FROM json_each({}))",
        sql_literal(&json)
    )
}

struct Page {
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
    more: bool,
}

async fn execute(
    db: &LocalDb,
    sql: String,
    offset: usize,
    limit: Option<usize>,
    read: cairn_core_base::storage::AdHocRead,
) -> DbResult<cairn_core_base::storage::AdHoc<Page>> {
    db.read_ad_hoc(read, move |conn| {
        let sql = sql.clone();
        Box::pin(async move {
            cairn_core_base::resource_support::sql_values::enter_query_only(conn).await;
            let mut rows = conn.query(&sql, ()).await?;
            let columns = rows.column_names();
            let mut skipped = 0;
            let mut out = Vec::new();
            let mut more = false;
            while let Some(row) = rows.next().await? {
                if skipped < offset {
                    skipped += 1;
                    continue;
                }
                if limit.is_some_and(|limit| out.len() >= limit) {
                    more = true;
                    break;
                }
                let mut values = Vec::with_capacity(row.column_count());
                for index in 0..row.column_count() {
                    values.push(row.get_value(index)?);
                }
                out.push(values);
            }
            Ok(Page {
                columns,
                rows: out,
                more,
            })
        })
    })
    .await
}

enum Lazy<'a> {
    Body(&'a str),
    Snippet(usize, &'a str),
    Row(&'a str),
}

impl Lazy<'_> {
    fn key(&self) -> &str {
        match self {
            Lazy::Body(key) | Lazy::Snippet(_, key) | Lazy::Row(key) => key,
        }
    }
}

fn lazy(value: &Value) -> Option<Lazy<'_>> {
    let Value::Text(text) = value else {
        return None;
    };
    let rest = text.strip_prefix(SENTINEL)?;
    if let Some(key) = rest.strip_prefix("b:") {
        return Some(Lazy::Body(key));
    }
    if let Some(key) = rest.strip_prefix("r:") {
        return Some(Lazy::Row(key));
    }
    let (number, key) = rest.strip_prefix('s')?.split_once(':')?;
    Some(Lazy::Snippet(number.parse().ok()?, key))
}

async fn thread_rows_json(db: &Arc<LocalDb>, keys: &BTreeSet<String>) -> HashMap<String, String> {
    let mut groups: BTreeMap<(&str, &str), Vec<(&str, &String)>> = BTreeMap::new();
    for key in keys {
        let Some(rest) = key.strip_prefix("thread_row:") else {
            continue;
        };
        let mut parts = rest.splitn(3, ':');
        if let (Some(thread_id), Some(table), Some(pk)) = (parts.next(), parts.next(), parts.next())
        {
            groups
                .entry((thread_id, table))
                .or_default()
                .push((pk, key));
        }
    }
    let mut out = HashMap::new();
    for ((thread_id, table), members) in groups {
        let db = cairn_core_base::threads::db_store::ThreadStore {
            thread_id: thread_id.to_string(),
            db: db.clone(),
        };
        let Ok(Some(shape)) = load_shape(&db, table).await else {
            continue;
        };
        let Some(pk) = shape.primary_key().cloned() else {
            continue;
        };
        let Some(pk_index) = shape
            .columns
            .iter()
            .position(|column| column.name == pk.name)
        else {
            continue;
        };
        let names: Vec<String> = shape
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect();
        let sql = format!(
            "SELECT {} FROM {} WHERE {} IN ({})",
            names
                .iter()
                .map(|name| quote_identifier(name))
                .collect::<Vec<_>>()
                .join(", "),
            quote_identifier(table),
            quote_identifier(&pk.name),
            (1..=members.len())
                .map(|index| format!("?{index}"))
                .collect::<Vec<_>>()
                .join(", ")
        );
        let params: Vec<Value> = members
            .iter()
            .map(|(pk_value, _)| coerce_for_column(&pk.decl_type, pk_value))
            .collect();
        let columns = names.clone();
        let rows = db
            .query_all(sql, params, move |row| {
                let mut object = serde_json::Map::new();
                for (index, name) in columns.iter().enumerate() {
                    object.insert(
                        name.clone(),
                        cairn_core_base::resource_support::sql_values::sql_value_to_json(
                            row.get_value(index)?,
                        ),
                    );
                }
                Ok((pk_segment(&row.get_value(pk_index)?), object))
            })
            .await;
        let Ok(rows) = rows else {
            continue;
        };
        for (pk_value, object) in rows {
            let Some(pk_value) = pk_value else {
                continue;
            };
            if let Some((_, key)) = members.iter().find(|(pk, _)| *pk == pk_value) {
                out.insert(
                    (*key).clone(),
                    serde_json::Value::Object(object).to_string(),
                );
            }
        }
    }
    out
}

async fn eligible_keys(
    metadata: &LocalDb,
    scope: &Scope,
    grant: &SearchGrant,
    keys: &BTreeSet<String>,
) -> Result<HashSet<String>, String> {
    let mut eligible = HashSet::new();
    let keys: Vec<&String> = keys.iter().collect();
    for chunk in keys.chunks(500) {
        let excluded = grant.sql_predicate("d", scope.searched_project());
        let sql = format!(
            "SELECT d.key FROM search_documents d WHERE d.key IN ({}) AND {}{excluded}",
            (1..=chunk.len())
                .map(|index| format!("?{index}"))
                .collect::<Vec<_>>()
                .join(", "),
            scope.sql_predicate("d")
        );
        let params: Vec<Value> = chunk
            .iter()
            .map(|key| Value::Text((*key).clone()))
            .collect();
        let found = metadata
            .query_all(sql, params, |row| row.text(0))
            .await
            .map_err(|error| format!("Search metadata unavailable: {error}"))?;
        eligible.extend(found);
    }
    Ok(eligible)
}

struct SnippetQuery<'a> {
    query: &'a str,
    authored: Option<AuthoredSearch>,
}

async fn hydrate(
    orch: &Orchestrator,
    index: &cairn_core_base::storage::SearchIndex,
    metadata: &LocalDb,
    scope: &Scope,
    grant: &SearchGrant,
    rows: &mut [Vec<Value>],
    hit_queries: &[SnippetQuery<'_>],
) -> Result<(), String> {
    let mut named = BTreeSet::new();
    for value in rows.iter().flatten() {
        match lazy(value) {
            Some(Lazy::Body(key) | Lazy::Snippet(_, key) | Lazy::Row(key)) => {
                named.insert(key.to_string());
            }
            None => {}
        }
    }
    if named.is_empty() {
        return Ok(());
    }
    let eligible = eligible_keys(metadata, scope, grant, &named).await?;
    let eligible = grant.drop_refused_files(orch, eligible).await;
    let mut bodies = BTreeSet::new();
    let mut snippets: BTreeMap<usize, BTreeSet<String>> = BTreeMap::new();
    let mut thread_rows = BTreeSet::new();
    for value in rows.iter().flatten() {
        match lazy(value).filter(|lazy| eligible.contains(lazy.key())) {
            Some(Lazy::Body(key)) => {
                bodies.insert(key.to_string());
            }
            Some(Lazy::Snippet(number, key)) => {
                snippets.entry(number).or_default().insert(key.to_string());
            }
            Some(Lazy::Row(key)) => {
                thread_rows.insert(key.to_string());
            }
            None => {}
        }
    }
    if bodies.is_empty() && snippets.is_empty() && thread_rows.is_empty() {
        return Ok(());
    }
    let failed = |error: DbError| format!("Reading indexed text failed: {error}");
    let bodies = index
        .stored_documents(&bodies.into_iter().collect::<Vec<_>>(), None)
        .map_err(failed)?;
    let mut excerpts: HashMap<usize, HashMap<String, String>> = HashMap::new();
    for (number, keys) in snippets {
        let Some(query) = number
            .checked_sub(1)
            .and_then(|index| hit_queries.get(index))
        else {
            continue;
        };
        let keys: Vec<String> = keys.into_iter().collect();
        let stored = match query.authored {
            Some(authored) => index.stored_documents_for_snippets(&keys, query.query, authored),
            None => index.stored_documents(&keys, Some(query.query)),
        }
        .map_err(failed)?;
        excerpts.insert(
            number,
            stored
                .into_iter()
                .filter_map(|(key, stored)| Some((key, stored.snippet?.text)))
                .collect(),
        );
    }
    let thread_rows = thread_rows_json(&orch.db.local, &thread_rows).await;

    let scrubber = Scrubber::new();
    let text = |value: Option<&String>| match value {
        Some(text) if !text.is_empty() => Value::Text(scrubber.scrub(text)),
        _ => Value::Null,
    };
    for value in rows.iter_mut().flatten() {
        let filled = match lazy(value) {
            Some(lazy) if !eligible.contains(lazy.key()) => Value::Null,
            Some(Lazy::Body(key)) => text(bodies.get(key).map(|stored| &stored.body)),
            Some(Lazy::Snippet(number, key)) => {
                text(excerpts.get(&number).and_then(|stored| stored.get(key)))
            }
            Some(Lazy::Row(key)) => text(thread_rows.get(key)),
            None => continue,
        };
        *value = filled;
    }
    Ok(())
}

pub(super) async fn run(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    scope: &Scope,
    grant: &SearchGrant,
    sql: &str,
    params: &[QueryParam],
    started: Instant,
) -> Result<RecordPage, String> {
    use cairn_core_base::resource_support::sql_policy;
    let error = match run_statement(orch, request, scope, grant, sql, params, started).await {
        Ok(page) => return Ok(page),
        Err(error)
            if error.starts_with(SQL_CUT_PREFIX) || error.starts_with(SQL_INTERRUPTED_PREFIX) =>
        {
            return Err(error)
        }
        Err(error) => error,
    };
    if let Some(decoded) = sql_policy::url_decoded_sql(sql) {
        match run_statement(orch, request, scope, grant, &decoded, params, started).await {
            Ok(mut page) => {
                let rows = page.body.trim_end_matches('\n').len();
                page.body.truncate(rows);
                page.body.push_str(&format!(
                    "\n\n{}\n",
                    sql_policy::url_decoded_sql_adjustment()
                ));
                return Ok(page);
            }
            Err(stopped)
                if stopped.starts_with(SQL_CUT_PREFIX)
                    || stopped.starts_with(SQL_INTERRUPTED_PREFIX) =>
            {
                return Err(format!(
                    "{stopped}\n\n{}",
                    sql_policy::url_decoded_sql_adjustment()
                ));
            }
            Err(_) => {}
        }
    }
    Err(sql_policy::with_encoding_hint(error, sql))
}

const SQL_CUT_PREFIX: &str = "SQL stopped after ";
const SQL_INTERRUPTED_PREFIX: &str = "SQL read interrupted ";

fn search_read_failure(error: DbError) -> String {
    match error {
        DbError::ReadBoundExceeded { bound, elapsed, .. } => format!(
            "{SQL_CUT_PREFIX}{elapsed:.1?}: /search?sql= reads are bounded at {bound:?}. \
             Narrow it: push text matching and dates into hits('query', \
             'kind=...&since=...'), filter on an indexed column (project, issue, thread, \
             created_at), or read EXPLAIN QUERY PLAN <statement> to see whether it scans."
        ),
        DbError::ReadInterruptedForMaintenance {
            elapsed,
            attempts,
            still_closed_after,
            ..
        } => format!(
            "{} Narrow it so it finishes between folds: push text matching and dates into \
             hits('query', 'kind=...&since=...') and filter on an indexed column (project, \
             issue, thread, created_at).",
            cairn_core_base::resource_support::sql_values::maintenance_interruption(
                elapsed,
                attempts,
                still_closed_after
            )
        ),
        error => format!("SQL query failed: {error}"),
    }
}

type RankedHits = (Vec<(String, f64)>, Option<String>);

fn ranked_hits(
    index: &cairn_core_base::storage::SearchIndex,
    query: &str,
    filters: &cairn_core::models::SearchFilters,
    project_ids: &[String],
    cap: Option<usize>,
) -> Result<RankedHits, String> {
    let found = index
        .search_keys(query, filters, Some(project_ids), cap)
        .map_err(|error| format!("hits('{query}') failed: {error}"))?;
    let note = cap.filter(|cap| found.matched > *cap).map(|cap| {
        let kept = match filters.order {
            SearchOrder::Relevance => "ranked top",
            SearchOrder::Oldest => "oldest",
            SearchOrder::Newest => "newest",
        };
        format!(
            "hits('{query}') matched {}; {kept} {cap} used; push filters into its second argument",
            found.matched
        )
    });
    Ok((found.hits, note))
}

async fn run_statement(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    scope: &Scope,
    grant: &SearchGrant,
    sql: &str,
    params: &[QueryParam],
    started: Instant,
) -> Result<RecordPage, String> {
    let limits = ReadLimits::for_request(request);
    let limit = parse_limit(params, limits, DEFAULT_ROWS, MAX_ROWS)?;
    let paged = limits == ReadLimits::Paged;
    let offset = parse_offset(
        params,
        paged.then_some(MAX_SQL_OFFSET),
        "page deeper with a WHERE on an ordered column (created_at < the last value seen) \
         instead",
    )?;
    let statement = sql.trim().trim_end_matches(';').trim();
    let plan = plan(statement, grant, limits)?;
    let db = &orch.db.local;
    let index = &orch.db.search_index();

    let mut notes = Vec::new();
    let mut hits_ctes = Vec::new();
    let mut hit_queries = Vec::new();
    for (position, call) in plan.hits.iter().enumerate() {
        let pairs = call
            .filters
            .split('&')
            .map(str::trim)
            .filter(|pair| !pair.is_empty())
            .map(|pair| pair.split_once('=').unwrap_or((pair, "")));
        let args = FilterArgs::parse(pairs, "hits()")?;
        let filters = index_filters(db, scope, &args, grant).await?;
        let (held, note) = ranked_hits(
            index,
            &call.query,
            &filters,
            &scope.project_ids,
            paged.then_some(HITS_CAP),
        )?;
        notes.extend(note);
        hits_ctes.push(hits_cte(position + 1, &held));
        hit_queries.push(SnippetQuery {
            query: &call.query,
            authored: filters.authored,
        });
    }

    let names = Names::load(db).await?;
    let statement = rewrite(
        statement,
        &plan,
        &view_ctes(scope, &names, grant, &hits_ctes, &hit_queries),
    );
    let metadata = index
        .metadata_db()
        .await
        .map_err(|error| format!("Search metadata unavailable: {error}"))?;
    let mut read = orch.resources().agent_sql_read(orch, request, params).await;
    read.bound = SEARCH_SQL_READ_BOUND;
    let read = execute(&metadata, statement, offset, limit, read)
        .await
        .map_err(search_read_failure)?;
    let mut page = read.value;
    hydrate(
        orch,
        index,
        &metadata,
        scope,
        grant,
        &mut page.rows,
        &hit_queries,
    )
    .await?;

    let shown = page.rows.len();
    let mut out = format!(
        "{shown} row{} from {} · {} ms\n",
        if shown == 1 { "" } else { "s" },
        scope.label,
        started.elapsed().as_millis()
    );
    if let Some(retry) = &read.retried {
        out.push_str(&cairn_core_base::resource_support::sql_values::maintenance_retry_note(retry));
        out.push('\n');
    }
    out.push_str(&page.columns.join("\t"));
    let mut unit_ends = Vec::with_capacity(shown);
    for row in page.rows {
        out.push('\n');
        out.push_str(
            &row.into_iter()
                .map(|value| {
                    cairn_core_base::resource_support::sql_values::render_sql_value(value, limits)
                })
                .collect::<Vec<_>>()
                .join("\t"),
        );
        unit_ends.push(record_end(&out));
    }
    for note in notes {
        out.push_str("\n\n");
        out.push_str(&note);
    }
    out.push('\n');
    Ok(RecordPage {
        body: out,
        noun: "rows",
        offset,
        limit,
        shown,
        total: None,
        more: page.more,
        prelude_lines: None,
        unit_ends: Some(unit_ends),
        continue_at: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::storage::{SearchDocumentMeta, SearchIndex};

    async fn file_and_library_metadata() -> (tempfile::TempDir, SearchIndex) {
        let dir = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create(dir.path().join("index")).unwrap();
        let meta = |key: &str, kind: &str, project: &str| SearchDocumentMeta {
            key: key.to_string(),
            kind: kind.to_string(),
            project_id: project.to_string(),
            issue: None,
            thread_id: None,
            job_id: None,
            node: None,
            turn: None,
            role: String::new(),
            title: key.to_string(),
            uri_base: "absolute".to_string(),
            uri_tail: format!("cairn://test/{key}"),
            authored_uri_tail: None,
            created_at: 1,
            parties: Vec::new(),
        };
        index
            .load_fixture(
                vec![
                    (meta("file:p:a.txt", "file", "p"), "pelagine".into()),
                    (meta("file:p:private/b.txt", "file", "p"), "pelagine".into()),
                    (meta("file:q:a.txt", "file", "q"), "pelagine".into()),
                    (meta("skill:p:x", "skill", "p"), "pelagine".into()),
                    (meta("skill::y", "skill", ""), "pelagine".into()),
                ],
                0,
                "",
            )
            .await
            .unwrap();
        (dir, index)
    }

    fn workspace_scope() -> Scope {
        Scope {
            label: "the workspace".to_string(),
            project_ids: vec!["p".to_string(), "q".to_string(), String::new()],
            project: None,
            thread_id: None,
            issue: None,
        }
    }

    fn run_in_p(checkout: &std::path::Path) -> SearchGrant {
        SearchGrant {
            excluded_kinds: Vec::new(),
            files: Some(grant::FileScope {
                project_id: "p".to_string(),
                checkout: checkout.to_path_buf(),
                changed: Default::default(),
                refused_prefixes: Vec::new(),
            }),
            run_project: Some("p".to_string()),
        }
    }

    const ALL_KEYS: [&str; 5] = [
        "file:p:a.txt",
        "file:p:private/b.txt",
        "file:q:a.txt",
        "skill:p:x",
        "skill::y",
    ];

    #[tokio::test]
    async fn a_newly_denied_file_is_gone_from_every_sql_relation() {
        let (_dir, index) = file_and_library_metadata().await;
        let metadata = index.metadata_db().await.unwrap();
        let scope = workspace_scope();
        let checkout = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(checkout.path().join("private")).unwrap();
        let mut denied = run_in_p(checkout.path());
        if let Some(files) = denied.files.as_mut() {
            files.refused_prefixes =
                grant::refused_prefixes(checkout.path(), &[checkout.path().join("private")]);
            assert_eq!(files.refused_prefixes, ["private"]);
        }
        let query = |sql: &str, grant: &SearchGrant| {
            let sql = format!(
                "WITH {} {sql}",
                view_ctes(&scope, &Names::default(), grant, &[], &[])
            );
            let metadata = metadata.clone();
            async move {
                metadata
                    .query_all(sql, (), |row| row.text(0))
                    .await
                    .unwrap()
            }
        };
        assert_eq!(
            query(
                "SELECT key FROM documents WHERE kind = 'file' ORDER BY key",
                &denied
            )
            .await,
            ["file:p:a.txt"]
        );
        assert_eq!(
            query(
                "SELECT CAST(count(*) AS TEXT) FROM documents WHERE kind = 'file'",
                &denied
            )
            .await,
            ["1"],
            "the refused file is in no aggregate"
        );
        let files = denied.files.as_ref().unwrap();
        assert!(files.refuses("private/b.txt"));
        assert!(!files.refuses("a.txt"));
        assert!(!files.refuses("privateer.txt"), "a prefix is a directory");
        assert_eq!(denied.refused_file_keys(), ["file:p:private"]);
        assert_eq!(denied.refused_file_key_prefixes(), ["file:p:private/"]);
        let keys: BTreeSet<String> = ALL_KEYS.iter().map(|key| key.to_string()).collect();
        let mut eligible: Vec<String> = eligible_keys(&metadata, &scope, &denied, &keys)
            .await
            .unwrap()
            .into_iter()
            .collect();
        eligible.sort();
        assert_eq!(eligible, ["file:p:a.txt", "skill:p:x"]);
    }

    #[tokio::test]
    async fn a_denied_file_ranked_first_takes_no_place_under_the_hits_cap() {
        let dir = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create(dir.path().join("index")).unwrap();
        let meta = |key: &str| SearchDocumentMeta {
            key: key.to_string(),
            kind: "file".to_string(),
            project_id: "p".to_string(),
            issue: None,
            thread_id: None,
            job_id: None,
            node: None,
            turn: None,
            role: String::new(),
            title: String::new(),
            uri_base: "absolute".to_string(),
            uri_tail: format!("cairn://test/{key}"),
            authored_uri_tail: None,
            created_at: 1,
            parties: Vec::new(),
        };
        let dense = "pelagine pelagine pelagine pelagine".to_string();
        let sparse = "pelagine among many other unrelated words here".to_string();
        index
            .load_fixture(
                vec![
                    (meta("file:p:private/b.txt"), dense.clone()),
                    (meta("file:p:private/c.txt"), dense),
                    (meta("file:p:a.txt"), sparse.clone()),
                    (meta("file:p:d.txt"), sparse),
                ],
                0,
                "",
            )
            .await
            .unwrap();
        let checkout = tempfile::tempdir().unwrap();
        let mut denied = run_in_p(checkout.path());
        denied.files.as_mut().unwrap().refused_prefixes = vec!["private".to_string()];
        let filters = |grant: &SearchGrant| cairn_core::models::SearchFilters {
            content_types: Some(vec![cairn_core::models::SearchContentType::File.to_string()]),
            exclude_keys: grant.refused_file_keys(),
            exclude_key_prefixes: grant.refused_file_key_prefixes(),
            file_project: grant.file_project().map(str::to_string),
            ..Default::default()
        };
        let projects = ["p".to_string()];
        let keys = |hits: Vec<(String, f64)>| -> Vec<String> {
            hits.into_iter().map(|(key, _)| key).collect()
        };

        let (open, note) = ranked_hits(
            &index,
            "pelagine",
            &filters(&run_in_p(checkout.path())),
            &projects,
            Some(2),
        )
        .unwrap();
        let mut open = keys(open);
        open.sort();
        assert_eq!(
            open,
            ["file:p:private/b.txt", "file:p:private/c.txt"],
            "the denied files outrank the permitted ones"
        );
        assert!(note.unwrap().contains("matched 4"));

        let (held, note) =
            ranked_hits(&index, "pelagine", &filters(&denied), &projects, Some(2)).unwrap();
        let mut held = keys(held);
        held.sort();
        assert_eq!(held, ["file:p:a.txt", "file:p:d.txt"]);
        assert_eq!(note, None, "two eligible matches fit a cap of two");

        let (held, note) =
            ranked_hits(&index, "pelagine", &filters(&denied), &projects, Some(1)).unwrap();
        assert_eq!(held.len(), 1);
        assert!(!held[0].0.starts_with("file:p:private/"));
        assert!(
            note.unwrap().contains("matched 2;"),
            "the note counts eligible matches only"
        );

        let newest = cairn_core::models::SearchFilters {
            order: SearchOrder::Newest,
            ..filters(&denied)
        };
        let phrase = "\"pelagine among many\"";
        let (held, note) = ranked_hits(&index, phrase, &newest, &projects, Some(1)).unwrap();
        assert_eq!(held.len(), 1);
        assert!(note.unwrap().contains("matched 2; newest 1 used"));
    }

    #[test]
    fn the_pre_query_refusal_is_the_credential_boundarys() {
        let names: Vec<&str> = cairn_common::auth::CREDENTIAL_FILES
            .iter()
            .copied()
            .chain(["clients/laptop.json", "notes.txt"])
            .collect();
        let os_home = tempfile::tempdir().unwrap();
        let root = os_home.path().canonicalize().unwrap();
        let homes = [".cairn", ".cairn-peer", ".cairn-dev-x"];
        for home in homes {
            std::fs::create_dir_all(root.join(home).join("clients")).unwrap();
            for file in &names {
                std::fs::write(root.join(home).join(file), "x").unwrap();
            }
        }
        let config_dir = root.join(".cairn");
        let floor = cairn_sandbox::OperatorCredentialFloor::new(Some(root.clone()), []);
        let scope = grant::FileScope {
            project_id: "p".to_string(),
            checkout: root.clone(),
            changed: Default::default(),
            refused_prefixes: grant::refused_prefixes(
                &root,
                &grant::refused_host_paths(&config_dir, Vec::new(), floor.clone()),
            ),
        };
        let canonical = floor.with_home(&config_dir);
        let mut refused = Vec::new();
        for home in homes {
            for file in &names {
                let path = format!("{home}/{file}");
                assert_eq!(
                    scope.refuses(&path),
                    canonical.names_credential(&root.join(&path)),
                    "{path}"
                );
                if scope.refuses(&path) {
                    refused.push(path);
                }
            }
        }
        for file in cairn_common::auth::CREDENTIAL_FILES {
            assert!(refused.contains(&format!(".cairn-peer/{file}")), "{file}");
        }
        assert!(refused.contains(&".cairn-peer/clients/laptop.json".to_string()));
        assert!(!refused.iter().any(|path| path.ends_with("notes.txt")));
    }

    #[tokio::test]
    async fn sql_views_and_hydration_hold_the_file_and_library_rules() {
        let (_dir, index) = file_and_library_metadata().await;
        let metadata = index.metadata_db().await.unwrap();
        let scope = workspace_scope();
        let checkout = tempfile::tempdir().unwrap();
        let in_p = run_in_p(checkout.path());
        let run_less = SearchGrant::default();
        let keys: BTreeSet<String> = ALL_KEYS.iter().map(|key| key.to_string()).collect();
        let sorted = |set: HashSet<String>| -> Vec<String> {
            let mut keys: Vec<String> = set.into_iter().collect();
            keys.sort();
            keys
        };

        assert_eq!(
            sorted(
                eligible_keys(&metadata, &scope, &in_p, &keys)
                    .await
                    .unwrap()
            ),
            ["file:p:a.txt", "file:p:private/b.txt", "skill:p:x"]
        );
        assert_eq!(
            sorted(
                eligible_keys(&metadata, &scope, &run_less, &keys)
                    .await
                    .unwrap()
            ),
            ["skill::y"]
        );

        let view = |grant: &SearchGrant| {
            format!(
                "WITH {} SELECT key FROM documents ORDER BY key",
                view_ctes(&scope, &Names::default(), grant, &[], &[])
            )
        };
        let rows = |sql: String| {
            let metadata = metadata.clone();
            async move {
                metadata
                    .query_all(sql, (), |row| row.text(0))
                    .await
                    .unwrap()
            }
        };
        assert_eq!(
            rows(view(&in_p)).await,
            ["file:p:a.txt", "file:p:private/b.txt", "skill:p:x"]
        );
        assert_eq!(rows(view(&run_less)).await, ["skill::y"]);

        let outbox =
            cairn_core_base::storage::migrated_test_db("search-sql-refused-files.db").await;
        let config = tempfile::tempdir().unwrap();
        let deny = vec![checkout.path().join("private")];
        std::fs::create_dir_all(&deny[0]).unwrap();
        let eligible = eligible_keys(&metadata, &scope, &in_p, &keys)
            .await
            .unwrap();
        let held = in_p
            .drop_refused_files_with(config.path(), &deny, &outbox, eligible)
            .await;
        assert_eq!(sorted(held), ["file:p:a.txt", "skill:p:x"]);
        let queued = outbox
            .query_all(
                "SELECT source_id, op FROM search_outbox WHERE source_table = 'project_files'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            queued,
            [("p:private/b.txt".to_string(), "delete".to_string())]
        );
    }

    #[test]
    fn a_search_read_interrupted_twice_says_so() {
        let message = search_read_failure(DbError::ReadInterruptedForMaintenance {
            caller: std::panic::Location::caller(),
            elapsed: std::time::Duration::from_secs(9),
            statement: "x".into(),
            attempts: 2,
            still_closed_after: None,
        });
        assert!(message.starts_with(SQL_INTERRUPTED_PREFIX), "{message}");
        assert!(
            message.contains("interrupted twice by database maintenance"),
            "{message}"
        );
        assert!(message.contains("no partial result"), "{message}");
        assert!(message.contains("hits('query'"), "{message}");
    }

    #[tokio::test]
    async fn the_planner_keeps_statements_to_the_views() {
        use cairn_common::protocol::{DispatchOrigin, RelayedProcess};
        use cairn_common::wire_vocabulary::ResidentRelayId;
        use cairn_db::storage::served_api::ServedApiClient;

        use cairn_core::internal::callback::api_client;

        let read_request = || McpCallbackRequest {
            tool: "read_batch".into(),
            ..Default::default()
        };
        let mut local = read_request();
        cairn_core_base::callback_binding::hold_to_machine_credential(&mut local).unwrap();
        let mut relay = read_request();
        cairn_core_base::callback_binding::hold_to_run_less_process(&mut relay).unwrap();
        relay.origin = Some(DispatchOrigin::RelayedRunLessProcess(RelayedProcess {
            relay_id: ResidentRelayId("relay".into()),
            process_key: "terminal".into(),
        }));
        let mut enrolled = read_request();
        let origin = api_client::origin(&ServedApiClient {
            id: "cli_00aa".into(),
            workspace_id: "default".into(),
            name: "Outside search reader".into(),
            key_hash: "fixture".into(),
            key_hint: None,
            source: "minted".into(),
            created_at: 1,
            revoked_at: None,
            revoked_by: None,
        })
        .unwrap();
        api_client::bind(&mut enrolled, origin);
        let agent_request = McpCallbackRequest {
            run_id: Some("run-a".into()),
            ..read_request()
        };
        let agent = grant::for_caller(&agent_request);
        let client = grant::for_caller(&enrolled);
        for sql in [
            "SELECT kind, count(*) FROM documents GROUP BY kind",
            "SELECT d.issue, count(*) n, max(d.created_at) last FROM hits('cairn-ext', \
             'kind=chat_turn&since=2026-11-01') h JOIN documents d USING (key) GROUP BY d.issue \
             ORDER BY n DESC",
            "SELECT key, uri, body FROM hits('x') JOIN documents USING (key) LIMIT 50",
            "SELECT d.body, h.snippet FROM hits('x') h, documents d WHERE d.key = h.key LIMIT 5",
            "SELECT * FROM thread_rows LIMIT 5",
            "WITH t AS (SELECT key FROM documents) SELECT count(*) FROM t",
            "EXPLAIN QUERY PLAN SELECT key FROM documents WHERE thread = 'harness'",
        ] {
            plan(sql, &agent, ReadLimits::Paged).unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        for (sql, grant, refusal) in [
            ("SELECT * FROM issues", &agent, "not a table here"),
            (
                "SELECT * FROM pragma_table_list()",
                &agent,
                "not a table here",
            ),
            ("SELECT * FROM main.documents", &agent, "not a table here"),
            (
                "SELECT key FROM search_documents",
                &agent,
                "storage beneath",
            ),
            ("PRAGMA table_info(documents)", &agent, "SELECT or WITH"),
            ("SELECT body FROM documents", &agent, "LIMIT n"),
            ("SELECT * FROM documents LIMIT 500", &agent, "LIMIT n"),
            (
                "WITH t AS (SELECT key, body AS b FROM documents) SELECT key, b FROM t LIMIT 5",
                &agent,
                "outermost SELECT",
            ),
            (
                "SELECT key FROM (SELECT * FROM documents) WHERE key > '' LIMIT 5",
                &agent,
                "outermost SELECT",
            ),
            (
                "SELECT key, body AS b FROM documents WHERE b LIKE '%x%' LIMIT 5",
                &agent,
                "lazy column",
            ),
            (
                "SELECT key, body FROM documents ORDER BY 2 LIMIT 5",
                &agent,
                "ordinal",
            ),
            (
                "SELECT key, body FROM documents ORDER BY key, (2) LIMIT 5",
                &agent,
                "ordinal",
            ),
            (
                "SELECT body, count(*) FROM documents GROUP BY ((1)) LIMIT 5",
                &agent,
                "ordinal",
            ),
            (
                "SELECT key FROM documents WHERE body LIKE '%x%'",
                &agent,
                "lazy column",
            ),
            (
                "SELECT upper(body) FROM documents LIMIT 5",
                &agent,
                "lazy column",
            ),
            (
                "SELECT key FROM documents ORDER BY snippet LIMIT 5",
                &agent,
                "lazy column",
            ),
            (
                "SELECT 1 FROM documents, hits(1)",
                &agent,
                "string literals",
            ),
            (
                "SELECT key FROM documents WHERE key IN hits('x')",
                &agent,
                "is a table",
            ),
            (
                "SELECT * FROM thread_rows LIMIT 5",
                &client,
                "not thread databases",
            ),
            (
                "DELETE FROM documents",
                &agent,
                "/search?sql= runs one SELECT",
            ),
            ("SELECT key FROM documents WHERE kind = 'x'", &agent, ""),
        ] {
            match plan(sql, grant, ReadLimits::Paged) {
                Ok(_) if refusal.is_empty() => {}
                Ok(_) => panic!("{sql} must be refused ({refusal})"),
                Err(error) => assert!(
                    !refusal.is_empty() && error.contains(refusal),
                    "{sql}: {error}"
                ),
            }
        }

        let statement =
            "WITH RECURSIVE t(n) AS (SELECT 1) SELECT n FROM t, hits('a', 'kind=post') h";
        for sql in [
            "SELECT body FROM documents",
            "SELECT * FROM documents LIMIT 500",
        ] {
            plan(sql, &agent, ReadLimits::Whole).unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        for sql in [
            "SELECT key, body FROM documents ORDER BY 2",
            "SELECT key FROM documents WHERE body LIKE '%x%'",
            "WITH t AS (SELECT key, body AS b FROM documents) SELECT key, b FROM t",
        ] {
            assert!(plan(sql, &agent, ReadLimits::Whole).is_err(), "{sql}");
        }

        let planned = plan(statement, &agent, ReadLimits::Paged).unwrap();
        let rewritten = rewrite(statement, &planned, "v AS (SELECT 1)");
        assert!(
            rewritten.starts_with("WITH RECURSIVE v AS (SELECT 1),\n t(n) AS (SELECT 1)"),
            "{rewritten}"
        );
        assert!(rewritten.ends_with("FROM t, __hits_1 h"), "{rewritten}");

        let dir = tempfile::tempdir().unwrap();
        let index = cairn_core_base::storage::SearchIndex::open_or_create(dir.path()).unwrap();
        let metadata = index.metadata_db().await.unwrap();
        metadata
            .execute_script(
                "INSERT INTO search_documents (key, kind, project_id, issue, thread_id, job_id,
                   node, turn, role, title, uri_base, uri_tail, created_at) VALUES
                 ('thread_row:th:journal:1', 'thread_row', 'p', NULL, 'th', NULL, NULL, NULL,
                  '', 'journal', 'thread', '/db/journal/1', 1),
                 ('comment:mine', 'comment', 'p', 1, NULL, NULL, NULL, NULL, 'user', '',
                  'project', '/1/comments/1', 1),
                 ('comment:theirs', 'comment', 'q', 1, NULL, NULL, NULL, NULL, 'user', '',
                  'project', '/1/comments/1', 1);",
            )
            .await
            .unwrap();
        let scope = Scope {
            label: "project p".into(),
            project_ids: vec!["p".into(), String::new()],
            project: Some(("p".into(), "p".into())),
            thread_id: None,
            issue: None,
        };
        let named: BTreeSet<String> = ["thread_row:th:journal:1", "comment:mine", "comment:theirs"]
            .map(String::from)
            .into();
        let as_client = eligible_keys(&metadata, &scope, &client, &named)
            .await
            .unwrap();
        assert_eq!(as_client, HashSet::from(["comment:mine".to_string()]));
        let as_agent = eligible_keys(&metadata, &scope, &agent, &named)
            .await
            .unwrap();
        assert!(
            as_agent.contains("thread_row:th:journal:1") && !as_agent.contains("comment:theirs")
        );

        let read = || cairn_core_base::storage::AdHocRead {
            bound: SEARCH_SQL_READ_BOUND,
            on_behalf_of: None,
        };
        let page = execute(
            &metadata,
            "SELECT key FROM search_documents ORDER BY key".into(),
            1,
            Some(1),
            read(),
        )
        .await
        .unwrap()
        .value;
        assert_eq!(page.rows, vec![vec![Value::Text("comment:theirs".into())]]);
        assert!(page.more);
        let past = execute(
            &metadata,
            "SELECT key FROM search_documents".into(),
            3,
            Some(1),
            read(),
        )
        .await
        .unwrap()
        .value;
        assert!(past.rows.is_empty() && !past.more);
        let overflow = [QueryParam {
            key: "offset".into(),
            value: usize::MAX.to_string(),
        }];
        let refusal = parse_offset(&overflow, Some(MAX_SQL_OFFSET), "why").unwrap_err();
        assert!(refusal.contains("from 0 to 100000"), "{refusal}");
        assert_eq!(parse_offset(&overflow, None, "why"), Ok(usize::MAX));

        let row_key = "thread_row:th:journal:1";
        let row_uri = "cairn://p/p/t/thread/db/journal/1";
        let mut row = index
            .document_metadata(&[row_key.to_owned()])
            .await
            .unwrap();
        index
            .load_fixture(
                vec![(row.remove(row_key).unwrap(), "pelagine".into())],
                0,
                "",
            )
            .await
            .unwrap();
        for (request, may_read_row) in [
            (&local, true),
            (&relay, true),
            (&enrolled, false),
            (&agent_request, true),
        ] {
            assert!(cairn_core::internal::callback::read_policy::is_run_less_readable(row_uri));
            assert_eq!(
                api_client::read_target_refusal(request, row_uri).as_deref(),
                if may_read_row {
                    None
                } else {
                    Some(api_client::DB_READ_REFUSAL)
                }
            );
            let grant = grant::for_caller(request);
            let filters = index_filters(&metadata, &scope, &FilterArgs::default(), &grant)
                .await
                .unwrap();
            let hits = index
                .search_in_projects("pelagine", Some(filters), &scope.project_ids)
                .unwrap();
            let expected = if may_read_row { vec![row_key] } else { vec![] };
            assert_eq!(
                hits.iter().map(|hit| hit.key.as_str()).collect::<Vec<_>>(),
                expected
            );
            match plan(
                "SELECT * FROM thread_rows LIMIT 5",
                &grant,
                ReadLimits::Paged,
            ) {
                Ok(_) => assert!(may_read_row),
                Err(error) => {
                    assert!(!may_read_row);
                    assert_eq!(error, grant::THREAD_ROWS_REFUSAL);
                }
            }
        }
    }
}
