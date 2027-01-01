use std::collections::HashSet;

use super::paging::ReadLimits;
use super::sql_policy::validate_read_only_sql;

pub const THREAD_ROWS_REFUSAL: &str = "Refused: this client's read grant covers rendered resources, not thread databases, so search returns it no \
     thread_row hits and has no thread_rows view or row column for it.";

const LAZY_LIMIT: u64 = 100;

const LAZY_COLUMNS: &[&str] = &["body", "snippet", "row"];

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

const OPERATOR_WORDS: &[&str] = &[
    "AND", "OR", "NOT", "IS", "IN", "LIKE", "GLOB", "MATCH", "REGEXP", "BETWEEN", "COLLATE",
    "ESCAPE", "ISNULL", "NOTNULL",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Word,
    Quoted,
    Str,
    Num,
    Punct,
}

#[derive(Debug, Clone)]
struct Token {
    kind: Kind,
    start: usize,
    end: usize,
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

fn matching_close(tokens: &[Token], open: usize) -> Option<usize> {
    let depth = tokens[open].depth;
    (open + 1..tokens.len())
        .find(|&index| tokens[index].is_punct(')') && tokens[index].depth == depth)
}

#[derive(Debug)]
pub struct HitsCall {
    start: usize,
    end: usize,
    pub query: String,
    pub filters: String,
}

#[derive(Debug)]
pub struct Plan {
    tokens: Vec<Token>,
    body: usize,
    pub hits: Vec<HitsCall>,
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

pub fn validate(sql: &str) -> Result<(), String> {
    plan(
        sql.trim().trim_end_matches(';').trim(),
        false,
        ReadLimits::Paged,
    )
    .map(drop)
}

pub fn plan(sql: &str, exclude_thread_rows: bool, limits: ReadLimits) -> Result<Plan, String> {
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
    validate_read_only_sql(sql)?;
    check_names(&tokens, exclude_thread_rows)?;
    let ctes = cte_names(&tokens);
    check_tables(&tokens, &ctes, exclude_thread_rows)?;
    let hits = hits_calls(&tokens)?;
    check_lazy(&tokens, exclude_thread_rows, limits)?;
    Ok(Plan { tokens, body, hits })
}

fn check_names(tokens: &[Token], exclude_thread_rows: bool) -> Result<(), String> {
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
        if exclude_thread_rows && (name == "thread_rows" || name == "row") {
            return Err(THREAD_ROWS_REFUSAL.to_string());
        }
    }
    Ok(())
}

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

fn check_tables(
    tokens: &[Token],
    ctes: &HashSet<String>,
    exclude_thread_rows: bool,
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
            "thread_rows" if exclude_thread_rows => return Err(THREAD_ROWS_REFUSAL.to_string()),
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

fn check_lazy(
    tokens: &[Token],
    exclude_thread_rows: bool,
    limits: ReadLimits,
) -> Result<(), String> {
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
        if name == "row" && exclude_thread_rows {
            return Err(THREAD_ROWS_REFUSAL.to_string());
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

pub fn rewrite(sql: &str, plan: &Plan, ctes: &str) -> String {
    let mut text = sql.to_string();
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
