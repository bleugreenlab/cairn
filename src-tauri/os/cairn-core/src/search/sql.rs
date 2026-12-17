//! `?sql=` on the search resources: one read-only statement over curated views.
//!
//! The statement runs on a connection to the search metadata file, which holds
//! nothing but `search_documents`, so no subquery, alias or pragma can reach a
//! table that is not in it. That bounds the statement, not hydration: a
//! placeholder is only text a statement could also write, so hydration fills
//! one only for a key the scope and grant admit, checked against the file.
//! Before the statement runs, the planner:
//!
//! - refuses any table but `documents`, `thread_rows`, `hits()` and the
//!   statement's own CTEs, so the views stay the contract while the storage
//!   table beneath them can change (an instructive check, not the boundary);
//! - replaces each `hits('query'[, 'filters'])` with a CTE of ranked keys from
//!   one index search, capped at [`HITS_CAP`] for a model-facing read and
//!   every match for a read from code;
//! - prepends the scoped views, with every project key and thread name read
//!   live from the main database and joined in, so none is ever stored;
//! - holds the lazy columns (`body`, `snippet`, `row`) to bare select-list
//!   items of the outermost SELECT, under a `LIMIT` of at most [`LAZY_LIMIT`]
//!   for a model-facing read (a read from code sizes its own result). They
//!   execute as sentinels and are filled after the statement, in one batched
//!   fetch each.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant};

use cairn_common::contract::AuthoredSearch;
use cairn_common::query::QueryParam;
use cairn_db::turso::Value;

use super::grant::{self, SearchGrant};
use super::resource::{
    index_filters, parse_limit, parse_offset, sql_literal, FilterArgs, Names, Scope, Scrubber,
};
use crate::callback::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use crate::resource_support::paging::{record_end, ReadLimits, RecordPage};
use crate::resource_support::sql_policy::validate_read_only_sql;
use crate::resource_support::sql_rows::coerce_for_column;
use crate::resource_support::sql_rows::load_shape;
use crate::resource_support::sql_rows::pk_segment;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_core_base::threads::db_schema::quote_identifier;

/// Ranked keys one `hits()` call contributes at most to a model-facing read;
/// a read from code joins every match, so its aggregates count them all.
pub(super) const HITS_CAP: usize = 1000;

/// The largest `LIMIT` a model-facing statement that selects a lazy column may
/// carry. A read from code needs no `LIMIT`: the lazy-column rules that keep a
/// placeholder from being tested hold either way.
const LAZY_LIMIT: u64 = 100;

/// Rows a statement returns by default, and at most.
const DEFAULT_ROWS: usize = 50;
const MAX_ROWS: usize = 200;
/// The deepest a `sql=` page starts. Skipped rows are stepped past, never
/// held, so this bounds the walk, not memory.
const MAX_SQL_OFFSET: usize = 100_000;

/// How long one search statement may run. The metadata file is a few million
/// rows; a scoped read answers in milliseconds, and a whole-corpus aggregate
/// in well under this.
pub(crate) const SEARCH_SQL_READ_BOUND: Duration = Duration::from_secs(5);

/// The private-use character that opens a lazy column's placeholder value.
const SENTINEL: char = '\u{E000}';

const LAZY_COLUMNS: &[&str] = &["body", "snippet", "row"];

/// Words that end a `FROM` list at its own depth.
const FROM_LIST_END: &[&str] = &[
    "WHERE",
    "GROUP",
    "ORDER",
    "HAVING",
    "LIMIT",
    "WINDOW",
    "UNION",
    "EXCEPT",
    "INTERSECT",
    "ON",
    "USING",
    "JOIN",
];

/// Clause words that mean a token is not in a select list.
const NOT_SELECT_LIST: &[&str] = &[
    "FROM",
    "WHERE",
    "GROUP",
    "ORDER",
    "HAVING",
    "LIMIT",
    "ON",
    "USING",
    "WINDOW",
    "BY",
    "VALUES",
    "PARTITION",
    "OVER",
    "CASE",
    "WHEN",
    "THEN",
    "ELSE",
    "RETURNING",
];

/// Words that continue an expression, so a lazy column followed by one is
/// being compared or combined rather than selected.
const OPERATOR_WORDS: &[&str] = &[
    "AND", "OR", "NOT", "IS", "IN", "LIKE", "GLOB", "MATCH", "REGEXP", "BETWEEN", "COLLATE",
    "ESCAPE", "ISNULL", "NOTNULL",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Word,
    /// A `"quoted"`, `` `quoted` `` or `[bracketed]` identifier.
    Quoted,
    Str,
    Num,
    Punct,
}

/// One lexical token, with its byte span and parenthesis depth. A `(` and its
/// `)` sit at the depth around them.
#[derive(Debug, Clone)]
struct Token {
    kind: Kind,
    start: usize,
    end: usize,
    /// The word, the identifier's or string's unquoted value, or the character.
    text: String,
    depth: usize,
}

impl Token {
    fn is_word(&self, word: &str) -> bool {
        self.kind == Kind::Word && self.text.eq_ignore_ascii_case(word)
    }

    fn is_any_word(&self, words: &[&str]) -> bool {
        self.kind == Kind::Word
            && words
                .iter()
                .any(|word| self.text.eq_ignore_ascii_case(word))
    }

    fn is_punct(&self, ch: char) -> bool {
        self.kind == Kind::Punct && self.text.len() == ch.len_utf8() && self.text.starts_with(ch)
    }

    /// The lowercased identifier a word or quoted identifier names.
    fn ident(&self) -> Option<String> {
        matches!(self.kind, Kind::Word | Kind::Quoted).then(|| self.text.to_ascii_lowercase())
    }
}

fn lex(sql: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let mut chars = sql.char_indices().peekable();
    let mut depth = 0usize;
    while let Some((start, ch)) = chars.next() {
        let next_is = |chars: &mut std::iter::Peekable<std::str::CharIndices<'_>>, want: char| {
            chars.peek().is_some_and(|(_, next)| *next == want)
        };
        let (kind, text) = match ch {
            c if c.is_whitespace() => continue,
            '-' if next_is(&mut chars, '-') => {
                for (_, c) in chars.by_ref() {
                    if c == '\n' {
                        break;
                    }
                }
                continue;
            }
            '/' if next_is(&mut chars, '*') => {
                chars.next();
                let mut previous = '\0';
                for (_, c) in chars.by_ref() {
                    if previous == '*' && c == '/' {
                        break;
                    }
                    previous = c;
                }
                continue;
            }
            '\'' => (Kind::Str, read_delimited(&mut chars, '\'')),
            '"' => (Kind::Quoted, read_delimited(&mut chars, '"')),
            '`' => (Kind::Quoted, read_delimited(&mut chars, '`')),
            '[' => {
                let mut text = String::new();
                for (_, c) in chars.by_ref() {
                    if c == ']' {
                        break;
                    }
                    text.push(c);
                }
                (Kind::Quoted, text)
            }
            c if c.is_ascii_alphabetic() || c == '_' => {
                let mut text = String::from(c);
                while let Some((_, next)) = chars.peek().copied() {
                    if next.is_ascii_alphanumeric() || next == '_' || next == '$' {
                        text.push(next);
                        chars.next();
                    } else {
                        break;
                    }
                }
                (Kind::Word, text)
            }
            c if c.is_ascii_digit() => {
                let mut text = String::from(c);
                while let Some((_, next)) = chars.peek().copied() {
                    if next.is_ascii_alphanumeric() || next == '.' {
                        text.push(next);
                        chars.next();
                    } else {
                        break;
                    }
                }
                (Kind::Num, text)
            }
            other => (Kind::Punct, other.to_string()),
        };
        let end = chars.peek().map_or(sql.len(), |(index, _)| *index);
        let token_depth = if kind == Kind::Punct && text == "(" {
            depth += 1;
            depth - 1
        } else if kind == Kind::Punct && text == ")" {
            depth = depth.saturating_sub(1);
            depth
        } else {
            depth
        };
        tokens.push(Token {
            kind,
            start,
            end,
            text,
            depth: token_depth,
        });
    }
    tokens
}

/// The text up to the closing `quote`, a doubled quote standing for one.
fn read_delimited(
    chars: &mut std::iter::Peekable<std::str::CharIndices<'_>>,
    quote: char,
) -> String {
    let mut text = String::new();
    while let Some((_, c)) = chars.next() {
        if c == quote {
            if chars.peek().is_some_and(|(_, next)| *next == quote) {
                chars.next();
                text.push(quote);
            } else {
                break;
            }
        } else {
            text.push(c);
        }
    }
    text
}

/// The index of the `)` that closes the `(` at `open`.
fn matching_close(tokens: &[Token], open: usize) -> Option<usize> {
    let depth = tokens[open].depth;
    (open + 1..tokens.len())
        .find(|&index| tokens[index].is_punct(')') && tokens[index].depth == depth)
}

/// One `hits('query'[, 'filters'])` call, by byte span.
#[derive(Debug)]
struct HitsCall {
    start: usize,
    end: usize,
    query: String,
    filters: String,
}

#[derive(Debug)]
struct Plan {
    tokens: Vec<Token>,
    /// The token that opens the statement proper, after any `EXPLAIN`.
    body: usize,
    hits: Vec<HitsCall>,
}

fn views_refusal(name: &str) -> String {
    format!(
        "`{name}` is not a table here: /search?sql= reads only `documents`, `thread_rows` and \
         `hits('query'[, 'filters'])`, plus CTEs the statement defines. Live application state is \
         cairn://db?sql=."
    )
}

const NESTED_LAZY_REFUSAL: &str =
    "body, snippet and row (and * over a view) may be selected only by \
     the outermost SELECT: inside a CTE or subquery they are placeholders, and anything the outer \
     statement tested would test the placeholder. Select metadata columns there, and the lazy \
     column at the top.";

fn lazy_refusal(name: &str) -> String {
    format!(
        "`{name}` is a lazy column, filled after the statement runs: it may appear only as a bare \
         select-list item, never in WHERE, ORDER BY, GROUP BY or inside a function or expression. \
         Match text through hits('query'), whose ranking and filters run in the index."
    )
}

const LIMIT_REFUSAL: &str = "A statement that selects a lazy column (body, snippet, row, or * \
     over a view) must end in LIMIT n with n at most 100: lazy columns are filled after LIMIT, in \
     one batched fetch. Add a LIMIT, or select metadata columns only.";

/// Refuse `sql` as an agent's model-facing search read would, without
/// running it.
pub(super) fn validate(sql: &str) -> Result<(), String> {
    plan(
        sql.trim().trim_end_matches(';').trim(),
        &SearchGrant::default(),
        ReadLimits::Paged,
    )
    .map(drop)
}

/// Validate `sql` for a read made for `limits` and work out what the rewrite
/// needs.
fn plan(sql: &str, grant: &SearchGrant, limits: ReadLimits) -> Result<Plan, String> {
    let tokens = lex(sql);
    let mut body = 0;
    if tokens.first().is_some_and(|token| token.is_word("EXPLAIN")) {
        body = 1;
        if tokens.get(1).is_some_and(|token| token.is_word("QUERY"))
            && tokens.get(2).is_some_and(|token| token.is_word("PLAN"))
        {
            body = 3;
        }
    }
    if !tokens
        .get(body)
        .is_some_and(|token| token.is_word("SELECT") || token.is_word("WITH"))
    {
        return Err(
            "/search?sql= runs one SELECT or WITH statement (EXPLAIN [QUERY PLAN] \
                    allowed) over documents, thread_rows and hits(); schema PRAGMAs belong to \
                    cairn://db"
                .to_string(),
        );
    }
    // After the statement-kind check, so a write is refused in search's terms
    // rather than cairn://db's.
    validate_read_only_sql(sql)?;
    check_names(&tokens, grant)?;
    let ctes = cte_names(&tokens);
    check_tables(&tokens, &ctes, grant)?;
    let hits = hits_calls(&tokens)?;
    check_lazy(&tokens, grant, limits)?;
    Ok(Plan { tokens, body, hits })
}

/// Names refused wherever they appear.
fn check_names(tokens: &[Token], grant: &SearchGrant) -> Result<(), String> {
    for token in tokens {
        let Some(name) = token.ident() else {
            continue;
        };
        if name == "search_documents" {
            return Err(
                "`search_documents` is the storage beneath the views: read `documents` \
                        (and `thread_rows`), which stay the contract while that table changes"
                    .to_string(),
            );
        }
        if name.starts_with("sqlite_") || name.starts_with("pragma_") {
            return Err(views_refusal(&token.text));
        }
        if name.starts_with("__") {
            return Err(format!(
                "`{}`: names beginning with __ are reserved for the planner",
                token.text
            ));
        }
        if grant.excludes(grant::THREAD_ROW_KIND) && (name == "thread_rows" || name == "row") {
            return Err(grant::THREAD_ROWS_REFUSAL.to_string());
        }
    }
    Ok(())
}

/// The CTE (and window) names a statement defines: `name [(columns)] AS
/// [NOT] [MATERIALIZED] (`.
fn cte_names(tokens: &[Token]) -> HashSet<String> {
    let mut names = HashSet::new();
    for index in 0..tokens.len() {
        let Some(name) = tokens[index].ident() else {
            continue;
        };
        let mut next = index + 1;
        if tokens.get(next).is_some_and(|token| token.is_punct('(')) {
            match matching_close(tokens, next) {
                Some(close) => next = close + 1,
                None => continue,
            }
        }
        if !tokens.get(next).is_some_and(|token| token.is_word("AS")) {
            continue;
        }
        next += 1;
        if tokens.get(next).is_some_and(|token| token.is_word("NOT")) {
            next += 1;
        }
        if tokens
            .get(next)
            .is_some_and(|token| token.is_word("MATERIALIZED"))
        {
            next += 1;
        }
        if tokens.get(next).is_some_and(|token| token.is_punct('(')) {
            names.insert(name);
        }
    }
    names
}

/// Every table a `FROM` or `JOIN` names is a view, `hits()`, a JSON table
/// function or one of the statement's CTEs.
fn check_tables(
    tokens: &[Token],
    ctes: &HashSet<String>,
    grant: &SearchGrant,
) -> Result<(), String> {
    let mut from_lists: Vec<usize> = Vec::new();
    for index in 0..tokens.len() {
        let token = &tokens[index];
        if token.is_punct(')') {
            from_lists.retain(|depth| *depth <= token.depth);
        }
        if token.is_any_word(FROM_LIST_END) {
            from_lists.retain(|depth| *depth != token.depth);
        }
        // `IS [NOT] DISTINCT FROM x` compares; it names no table.
        let comparison = token.is_word("FROM")
            && index > 0
            && tokens[index - 1].is_word("DISTINCT")
            && index > 1
            && (tokens[index - 2].is_word("IS") || tokens[index - 2].is_word("NOT"));
        if token.is_word("FROM") && !comparison {
            from_lists.push(token.depth);
        }
        let table_position = (token.is_word("FROM") && !comparison)
            || token.is_word("JOIN")
            || (token.is_punct(',') && from_lists.contains(&token.depth));
        if !table_position {
            continue;
        }
        let Some(next) = tokens.get(index + 1) else {
            continue;
        };
        let Some(name) = next.ident() else {
            continue;
        };
        let after = tokens.get(index + 2);
        if after.is_some_and(|token| token.is_punct('.')) {
            let member = tokens
                .get(index + 3)
                .map_or("", |token| token.text.as_str());
            return Err(views_refusal(&format!("{}.{member}", next.text)));
        }
        if after.is_some_and(|token| token.is_punct('(')) {
            if matches!(name.as_str(), "hits" | "json_each" | "json_tree") {
                continue;
            }
            return Err(views_refusal(&format!("{}()", next.text)));
        }
        match name.as_str() {
            "documents" => {}
            "thread_rows" if grant.excludes(grant::THREAD_ROW_KIND) => {
                return Err(grant::THREAD_ROWS_REFUSAL.to_string())
            }
            "thread_rows" => {}
            _ if ctes.contains(&name) => {}
            _ => return Err(views_refusal(&next.text)),
        }
    }
    Ok(())
}

const HITS_USAGE: &str = "hits() takes one or two string literals: hits('query') or \
     hits('query', 'kind=chat_turn&since=2026-11-01')";

fn hits_calls(tokens: &[Token]) -> Result<Vec<HitsCall>, String> {
    let mut calls = Vec::new();
    for index in 0..tokens.len() {
        if !(tokens[index].is_word("hits")
            && tokens
                .get(index + 1)
                .is_some_and(|token| token.is_punct('(')))
        {
            continue;
        }
        let in_table_position = index > 0
            && (tokens[index - 1].is_word("FROM")
                || tokens[index - 1].is_word("JOIN")
                || tokens[index - 1].is_punct(','));
        if !in_table_position {
            return Err(
                "hits() is a table: use it in FROM or JOIN, as in SELECT d.uri, h.rank \
                        FROM hits('query') h JOIN documents d USING (key)"
                    .to_string(),
            );
        }
        let arg = |offset: usize| tokens.get(index + offset);
        let query = match arg(2) {
            Some(token) if token.kind == Kind::Str => token.text.clone(),
            _ => return Err(HITS_USAGE.to_string()),
        };
        let (filters, close) = match (arg(3), arg(4), arg(5)) {
            (Some(close), _, _) if close.is_punct(')') => (String::new(), close),
            (Some(comma), Some(filters), Some(close))
                if comma.is_punct(',') && filters.kind == Kind::Str && close.is_punct(')') =>
            {
                (filters.text.clone(), close)
            }
            _ => return Err(HITS_USAGE.to_string()),
        };
        calls.push(HitsCall {
            start: tokens[index].start,
            end: close.end,
            query,
            filters,
        });
    }
    Ok(calls)
}

/// Whether the item spanning tokens `first..=last` is a bare select-list item:
/// opened by `SELECT`, `DISTINCT`, `ALL` or a comma, closed by a comma, `FROM`,
/// `AS`, `)`, the end or an implicit alias, and in a select list at its depth.
fn bare_select_item(tokens: &[Token], first: usize, last: usize) -> bool {
    let opened = first > 0
        && (tokens[first - 1].is_any_word(&["SELECT", "DISTINCT", "ALL"])
            || tokens[first - 1].is_punct(','));
    if !opened {
        return false;
    }
    let closed = match tokens.get(last + 1) {
        None => true,
        Some(next) => {
            next.is_punct(',')
                || next.is_punct(')')
                || next.is_word("FROM")
                || next.is_word("AS")
                || (next.kind == Kind::Quoted)
                || (next.kind == Kind::Word && !next.is_any_word(OPERATOR_WORDS))
        }
    };
    if !closed {
        return false;
    }
    let depth = tokens[first].depth;
    for token in tokens[..first].iter().rev() {
        if token.depth < depth {
            // Left the item's parentheses: a function's arguments or an
            // expression's grouping, not a select list.
            return false;
        }
        if token.depth == depth {
            if token.is_word("SELECT") {
                return true;
            }
            if token.is_any_word(NOT_SELECT_LIST) {
                return false;
            }
        }
    }
    false
}

/// The alias a bare select item ending at `last` is given (`body AS b`,
/// `body b`), with the index of the alias token.
fn item_alias(tokens: &[Token], last: usize) -> Option<(usize, String)> {
    let at = if tokens.get(last + 1)?.is_word("AS") {
        last + 2
    } else {
        last + 1
    };
    let alias = tokens.get(at)?;
    let named = alias.kind == Kind::Quoted
        || (alias.kind == Kind::Word
            && !alias.is_any_word(NOT_SELECT_LIST)
            && !alias.is_any_word(OPERATOR_WORDS));
    named.then(|| (at, alias.text.to_ascii_lowercase()))
}

/// A result-column ordinal in a top-level `ORDER BY` or `GROUP BY` term,
/// which would sort or group by whatever placeholder sits in that column.
/// SQLite reads `(2)` and `+2` as the ordinal too, so a number that opens a
/// term behind any parentheses or sign counts; so, conservatively, does one
/// opening a function's arguments.
fn has_ordinal_term(tokens: &[Token]) -> bool {
    let mut in_terms = false;
    let mut term_start = false;
    for (index, token) in tokens.iter().enumerate() {
        if token.depth == 0 {
            if token.is_word("BY")
                && index > 0
                && (tokens[index - 1].is_word("ORDER") || tokens[index - 1].is_word("GROUP"))
            {
                (in_terms, term_start) = (true, true);
                continue;
            }
            if token.is_any_word(&["LIMIT", "HAVING", "WINDOW", "SELECT", "UNION"]) {
                (in_terms, term_start) = (false, false);
                continue;
            }
        }
        if !in_terms {
            continue;
        }
        if term_start && token.kind == Kind::Num {
            return true;
        }
        term_start = token.is_punct('(')
            || token.is_punct('+')
            || token.is_punct('-')
            || (token.depth == 0 && token.is_punct(','));
    }
    false
}

fn check_lazy(tokens: &[Token], grant: &SearchGrant, limits: ReadLimits) -> Result<(), String> {
    let mut selects_lazy = false;
    let mut aliases: Vec<(usize, String)> = Vec::new();
    for index in 0..tokens.len() {
        let token = &tokens[index];
        let first = if index >= 2 && tokens[index - 1].is_punct('.') {
            index - 2
        } else {
            index
        };
        if token.is_punct('*') {
            let star = index > 0
                && (tokens[index - 1].is_punct('.')
                    || tokens[index - 1].is_any_word(&["SELECT", "DISTINCT", "ALL"])
                    || tokens[index - 1].is_punct(','));
            if star && bare_select_item(tokens, first, index) {
                // A star below the top level carries the placeholders into a
                // CTE or subquery, where the outer statement could test them.
                if token.depth > 0 {
                    return Err(NESTED_LAZY_REFUSAL.to_string());
                }
                selects_lazy = true;
            }
            continue;
        }
        let Some(name) = token.ident() else {
            continue;
        };
        if !LAZY_COLUMNS.contains(&name.as_str())
            || tokens.get(index + 1).is_some_and(|next| next.is_punct('('))
            || (index > 0 && tokens[index - 1].is_word("AS"))
        {
            continue;
        }
        if name == "row" && grant.excludes(grant::THREAD_ROW_KIND) {
            return Err(grant::THREAD_ROWS_REFUSAL.to_string());
        }
        if !bare_select_item(tokens, first, index) {
            return Err(lazy_refusal(&token.text));
        }
        if token.depth > 0 {
            return Err(NESTED_LAZY_REFUSAL.to_string());
        }
        if let Some(alias) = item_alias(tokens, index) {
            aliases.push(alias);
        }
        selects_lazy = true;
    }
    // SQLite lets WHERE, GROUP BY and ORDER BY name a result column's alias,
    // which would test the placeholder rather than the text.
    for (at, token) in tokens.iter().enumerate() {
        let Some(name) = token.ident() else {
            continue;
        };
        if aliases
            .iter()
            .any(|(defined, alias)| *alias == name && *defined != at)
        {
            return Err(lazy_refusal(&token.text));
        }
    }
    if selects_lazy {
        if has_ordinal_term(tokens) {
            return Err(lazy_refusal("a result-column ordinal"));
        }
        if limits == ReadLimits::Paged {
            check_limit(tokens)?;
        }
    }
    Ok(())
}

/// The statement ends in `LIMIT n [OFFSET m]` or `LIMIT m, n` with `n` at most
/// [`LAZY_LIMIT`].
fn check_limit(tokens: &[Token]) -> Result<(), String> {
    let Some(position) = tokens
        .iter()
        .rposition(|token| token.depth == 0 && token.is_word("LIMIT"))
    else {
        return Err(LIMIT_REFUSAL.to_string());
    };
    let count = match &tokens[position + 1..] {
        [count] => count,
        [count, offset, _] if offset.is_word("OFFSET") => count,
        [_, comma, count] if comma.is_punct(',') => count,
        _ => return Err(LIMIT_REFUSAL.to_string()),
    };
    match count.text.parse::<u64>() {
        Ok(count) if count <= LAZY_LIMIT => Ok(()),
        _ => Err(LIMIT_REFUSAL.to_string()),
    }
}

/// The scoped views, the live names they join, and each `hits()` CTE.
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
             WHEN 'thread' THEN 'cairn://p/' || ({project}) || '/' || ({thread}) || ({tail}) \
             ELSE 'cairn://p/' || ({project}) || ({tail}) END"
        )
    };
    let excludes_rows = grant.excludes(grant::THREAD_ROW_KIND);
    // Title-less chat documents carry only authored text. An ordinary scan
    // must not discover them, but documents can still be joined to a
    // verified hit from this statement.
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
    let mut ctes = vec![
        format!(
            "__names(p, t) AS (SELECT {}, {})",
            sql_literal(&json(&names.projects)),
            // A thread's address path beneath its project, rendered by its
            // home: `name`, or `parent/child` for a child thread.
            sql_literal(&json(
                &names
                    .threads
                    .iter()
                    .map(|(id, home)| (id.clone(), home.path()))
                    .collect::<std::collections::HashMap<_, _>>()
            ))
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

/// The statement with each `hits()` call replaced by its CTE and the views
/// prepended, merged into the statement's own `WITH [RECURSIVE]`.
fn rewrite(sql: &str, plan: &Plan, ctes: &str) -> String {
    let mut text = sql.to_string();
    // Back to front, so each splice leaves the earlier spans where they were.
    // Every call sits after the statement's opening token.
    for (index, call) in plan.hits.iter().enumerate().rev() {
        text.replace_range(call.start..call.end, &format!("__hits_{}", index + 1));
    }
    let body = &plan.tokens[plan.body];
    let explain = &text[..body.start];
    if body.is_word("WITH") {
        let (recursive, rest) = match plan.tokens.get(plan.body + 1) {
            Some(next) if next.is_word("RECURSIVE") => ("RECURSIVE ", next.end),
            _ => ("", body.end),
        };
        format!("{explain}WITH {recursive}{ctes},\n{}", &text[rest..])
    } else {
        format!("{explain}WITH {ctes}\n{}", &text[body.start..])
    }
}

struct Page {
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
    more: bool,
}

/// Run the statement and keep rows `offset..offset + limit`, or every row past
/// `offset` when `limit` is `None`: the skipped prefix is stepped past without
/// reading a cell, so memory holds one page.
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
            crate::resource_support::sql_values::enter_query_only(conn).await;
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

/// A lazy column's placeholder: what to fill it with.
enum Lazy<'a> {
    Body(&'a str),
    /// The `hits()` call (1-based) and the key.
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

/// Each thread row as a JSON object of its columns, read live from its store.
async fn thread_rows_json(keys: &BTreeSet<String>) -> HashMap<String, String> {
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
        let Ok(Some(db)) = cairn_core_base::threads::store::open_existing(thread_id).await else {
            continue;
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
                        crate::resource_support::sql_values::sql_value_to_json(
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

/// The keys of `keys` the views would have shown this caller: inside `scope`
/// and of a kind its grant admits. A placeholder is only text, which a
/// statement can also produce (`char(57344) || 'r:...'`), so a key earns
/// hydration by this check, never by its shape.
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

/// Fill every lazy placeholder in `rows`: bodies and snippets from the index's
/// stored text, rows from their thread stores, all scrubbed. A placeholder
/// naming a key outside the caller's scope or grant becomes NULL.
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
    // A file body is held to what `read` serves this caller now, as a
    // ranked hit is.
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
    let thread_rows = thread_rows_json(&thread_rows).await;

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

/// Run one `?sql=` read in `scope`. When the statement as sent fails and is
/// URL-encoded, its decoding is tried, and run with an `Adjusted:` note when
/// that is valid; otherwise the first failure is returned, saying `sql=` takes
/// literal SQL when the value carried `%XX` escapes. A statement cut at its
/// bound is never retried.
pub(super) async fn run(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    scope: &Scope,
    grant: &SearchGrant,
    sql: &str,
    params: &[QueryParam],
    started: Instant,
) -> Result<RecordPage, String> {
    use crate::resource_support::sql_policy;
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
            // The decoding ran and was stopped: that says more than the raw
            // text's parse error.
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
/// How [`crate::resource_support::sql_values::maintenance_interruption`]
/// opens: such a read is not run again under another decoding.
const SQL_INTERRUPTED_PREFIX: &str = "SQL read interrupted ";

/// What a `/search?sql=` reader is told when its read produced no page.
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
            crate::resource_support::sql_values::maintenance_interruption(
                elapsed,
                attempts,
                still_closed_after
            )
        ),
        error => format!("SQL query failed: {error}"),
    }
}

/// Ranked `(source key, score)` pairs, and the note a cut list carries.
type RankedHits = (Vec<(String, f64)>, Option<String>);

/// One `hits()` call's ranked keys, capped at `cap`, and the note a cut list
/// carries. Whatever the grant holds back, refused files included, is a
/// must-not term in `filters`, so it is neither counted in the note nor
/// ranked ahead of an eligible match: a refused key would otherwise surface
/// in joins and aggregates though no view row carries it.
fn ranked_hits(
    index: &cairn_core_base::storage::SearchIndex,
    query: &str,
    filters: &crate::models::SearchFilters,
    project_ids: &[String],
    cap: Option<usize>,
) -> Result<RankedHits, String> {
    let found = index
        .search_keys(query, filters, Some(project_ids), cap)
        .map_err(|error| format!("hits('{query}') failed: {error}"))?;
    let note = cap.filter(|cap| found.matched > *cap).map(|cap| {
        format!(
            "hits('{query}') matched {}; ranked top {cap} used; push filters into its second \
             argument",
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
        out.push_str(&crate::resource_support::sql_values::maintenance_retry_note(retry));
        out.push('\n');
    }
    out.push_str(&page.columns.join("\t"));
    let mut unit_ends = Vec::with_capacity(shown);
    for row in page.rows {
        out.push('\n');
        out.push_str(
            &row.into_iter()
                .map(|value| crate::resource_support::sql_values::render_sql_value(value, limits))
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

    /// Files of projects `p` and `q`, one of `p`'s under a deny entry, and a
    /// skill in `p`'s scope and in the workspace's, as index metadata.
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

    /// A deny entry inside the checkout, added after the file was indexed,
    /// holds it back before any statement runs: no `documents` row (so no
    /// title, address or share of an aggregate), no `hits()` match, and no
    /// hydration.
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

    /// A newly denied file that outranks every permitted match is neither
    /// counted nor takes a place under the cap: the permitted match below it
    /// fills the capped list, and the cut note counts only what is eligible.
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
        // Files are an outside kind: a search that names no kind is a
        // records search and never returns one.
        let filters = |grant: &SearchGrant| crate::models::SearchFilters {
            content_types: Some(vec![crate::models::SearchContentType::File.to_string()]),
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
    }

    /// The pre-query refusal is the operator credential boundary's: every
    /// credential file it covers in any Cairn home inside the checkout is
    /// refused (the sealed store and a peer home's secret, not only this
    /// install's operator credential), and nothing else is.
    #[test]
    fn the_pre_query_refusal_is_the_credential_boundarys() {
        // Every name the boundary covers, read from the shared list so this
        // test names no credential constant itself.
        let names: Vec<&str> = cairn_common::auth::CREDENTIAL_FILES
            .iter()
            .copied()
            .chain(["notes.txt"])
            .collect();
        // A project rooted at the OS home holds every Cairn home in its tree:
        // this install's, a peer's, and another install's dev-instance home.
        let os_home = tempfile::tempdir().unwrap();
        let root = os_home.path().canonicalize().unwrap();
        let homes = [".cairn", ".cairn-peer", ".cairn-dev-x"];
        for home in homes {
            std::fs::create_dir_all(root.join(home)).unwrap();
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
        // A peer home's every credential file, not only this install's
        // operator credential.
        for file in cairn_common::auth::CREDENTIAL_FILES {
            assert!(refused.contains(&format!(".cairn-peer/{file}")), "{file}");
        }
        assert!(!refused.iter().any(|path| path.ends_with("notes.txt")));
    }

    /// The `documents` view and SQL hydration's gate apply the rules ranked
    /// reads apply: a run in `p` sees `p`'s files and `p`'s definitions; a
    /// caller with no run sees no files and the workspace's definitions. A
    /// body whose path a deny entry now covers is not hydrated, and its
    /// delete is queued.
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

        // Hydration's gate.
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

        // The documents view.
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

        // The refusal step hydration runs on its eligible keys.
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

    /// A search read maintenance kept from finishing says so, says nothing
    /// partial was kept, is never retried under a decoding, and says how to
    /// narrow it in search's own terms.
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

    /// The planner admits statements over the views and refuses the rest with
    /// the reason, and its rewrite merges into the statement's own `WITH`.
    #[tokio::test]
    async fn the_planner_keeps_statements_to_the_views() {
        use cairn_common::protocol::{DispatchOrigin, RelayedProcess};
        use cairn_common::wire_vocabulary::ResidentRelayId;
        use cairn_db::storage::served_api::ServedApiClient;

        use crate::callback::{api_client, run_bearer};

        let read_request = || McpCallbackRequest {
            tool: "read_batch".into(),
            ..Default::default()
        };
        let mut local = read_request();
        run_bearer::hold_to_machine_credential(&mut local).unwrap();
        let mut relay = read_request();
        run_bearer::hold_to_run_less_process(&mut relay).unwrap();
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
        // A read from code sizes its own result, so a lazy column needs no
        // LIMIT; the rules that keep its placeholder untested still hold.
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

        // Hydration trusts no placeholder's shape: a key a statement forged
        // with char(57344) is filled only when the scope and grant admit it.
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

        // A page past an offset holds only its own rows, and an offset past
        // the walk's bound is refused rather than added to.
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
        // A read from code has no offset ceiling.
        assert_eq!(parse_offset(&overflow, None, "why"), Ok(usize::MAX));

        // Exercise the same caller grant against the ranked index and the SQL
        // planner. Both local doors admit direct reads of the indexed row's URI.
        let row_key = "thread_row:th:journal:1";
        let row_uri = "cairn://p/p/thread/db/journal/1";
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
            assert!(crate::callback::read_policy::is_run_less_readable(row_uri));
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
