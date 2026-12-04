//! The row grammar shared by both database stores: a thread's own database
//! (`cairn://p/P/NAME/db/<table>[/<pk>]`, writable by its owner) and the
//! application database (`cairn://db/<table>[/<pk>]`, structurally read-only).
//!
//! One module answers for both so the two stores cannot grow different read
//! grammars: the table shape, the query keys, value coercion, the SQL builders,
//! the rendering, and the live-schema affordance all live here, and the callers
//! differ only in which `LocalDb` they hand in, the URI root, and whether the
//! store is writable.
//!
//! Every identifier is quoted and every value is bound. No caller-supplied text
//! is ever spliced into SQL.

use cairn_common::adjustment::{nearest, unique_nearest, Adjustment};
use cairn_common::contract::ChangeMode;
use cairn_common::query::QueryParam;
use cairn_common::read::{
    ActionSpec, Affordance, AffordanceSpec, KeyInfo, NaturalUnit, SegmentKind,
};
use cairn_db::turso::Value;
use cairn_uri::{
    build_db_row_uri, build_db_table_uri, reserved_table_segment_refusal, CairnResource,
    ResourceKind, RESERVED_TABLE_SEGMENT,
};

use super::common::{affordance_spec_for_kind, find_query_value, render_affordance};
use super::paging::{sql_limit, sql_offset, ReadLimits};
use super::read::{
    enter_query_only, render_sql_value, sql_value_to_json, RenderedResource, DB_SQL_DEFAULT_LIMIT,
    DB_SQL_MAX_LIMIT,
};
use super::sql_schema::quote_identifier;
use crate::mcp::text_replacement::TextReplacement;
use crate::storage::{DbResult, LocalDb};

/// Markdown cells longer than this are cut on a model's read; `format=json`
/// carries full values. A read from code has no context to protect, so its
/// cells are whole.
const CELL_MAX_CHARS: usize = 120;

/// One column, as `PRAGMA table_info` reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Column {
    pub name: String,
    /// The declared type, verbatim; empty when the column declared none.
    pub decl_type: String,
    pub not_null: bool,
    pub default: Option<String>,
    /// 1-based position in the primary key, 0 when not part of it.
    pub pk: i64,
    /// Set when the table's schema validates or reads this column as JSON;
    /// see [`json_columns`].
    pub json: Option<JsonShape>,
}

/// What a JSON column must hold, as far as its schema says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JsonShape {
    /// `json_type(col) = 'array'`, or `json_array_length(col)`.
    Array,
    /// `json_type(col) = 'object'`.
    Object,
    /// Any JSON text.
    Any,
}

impl JsonShape {
    pub(crate) fn described(self) -> &'static str {
        match self {
            Self::Array => "a JSON array",
            Self::Object => "a JSON object",
            Self::Any => "JSON text",
        }
    }

    fn example(self) -> &'static str {
        match self {
            Self::Array => "[\"…\", \"…\"]",
            Self::Object => "{\"key\": \"…\"}",
            Self::Any => "[\"…\"] or {\"key\": \"…\"}",
        }
    }

    fn admits(self, value: &serde_json::Value) -> bool {
        match self {
            Self::Array => value.is_array(),
            Self::Object => value.is_object(),
            Self::Any => true,
        }
    }
}

/// One lexeme of schema SQL, for [`json_columns`]: a word (bare or quoted
/// identifier), a string literal, or a punctuation character.
#[derive(Debug, PartialEq)]
enum SchemaToken {
    Word(String),
    Text(String),
    Punct(char),
}

fn schema_tokens(sql: &str) -> Vec<SchemaToken> {
    let mut chars = sql.chars().peekable();
    let mut out = Vec::new();
    while let Some(ch) = chars.next() {
        match ch {
            '\'' | '"' | '`' | '[' => {
                let close = if ch == '[' { ']' } else { ch };
                let mut text = String::new();
                while let Some(next) = chars.next() {
                    if next == close {
                        // A doubled quote is one literal quote.
                        if close != ']' && chars.peek() == Some(&close) {
                            chars.next();
                        } else {
                            break;
                        }
                    }
                    text.push(next);
                }
                out.push(if ch == '\'' {
                    SchemaToken::Text(text)
                } else {
                    SchemaToken::Word(text)
                });
            }
            '-' if chars.peek() == Some(&'-') => {
                for next in chars.by_ref() {
                    if next == '\n' {
                        break;
                    }
                }
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut previous = ' ';
                for next in chars.by_ref() {
                    if previous == '*' && next == '/' {
                        break;
                    }
                    previous = next;
                }
            }
            c if c.is_alphanumeric() || c == '_' => {
                let mut word = String::from(c);
                while let Some(&next) = chars.peek() {
                    if next.is_alphanumeric() || next == '_' || next == '$' {
                        word.push(next);
                        chars.next();
                    } else {
                        break;
                    }
                }
                out.push(SchemaToken::Word(word));
            }
            c if c.is_whitespace() => {}
            c => out.push(SchemaToken::Punct(c)),
        }
    }
    out
}

/// The columns a table's own SQL (its `CREATE TABLE`, indexes and triggers)
/// hands to a `json_*` function as the first argument, keyed by lowercased
/// name, with the shape a `json_type(col) = '…'` comparison or
/// `json_array_length(col)` pins. The engine refuses non-JSON for such a
/// column, or its readers fail on it, whichever table declares it.
fn json_columns(
    table: &str,
    schema_sql: &[String],
) -> std::collections::HashMap<String, JsonShape> {
    use SchemaToken::{Punct, Text, Word};
    let mut found = std::collections::HashMap::new();
    for sql in schema_sql {
        let tokens = schema_tokens(sql);
        for (index, token) in tokens.iter().enumerate() {
            let Word(function) = token else {
                continue;
            };
            let function = function.to_ascii_lowercase();
            if !function.starts_with("json") || tokens.get(index + 1) != Some(&Punct('(')) {
                continue;
            }
            // The first argument: `col`, or `NEW.col`, `OLD.col` or
            // `<table>.col`. A trigger may read another table's column of the
            // same name, which says nothing about this one.
            let mut at = index + 2;
            if tokens.get(at + 1) == Some(&Punct('.')) {
                let ours = matches!(tokens.get(at), Some(Word(qualifier))
                    if ["new", "old", table].iter().any(|name| qualifier.eq_ignore_ascii_case(name)));
                if !ours {
                    continue;
                }
                at += 2;
            }
            let Some(Word(column)) = tokens.get(at) else {
                continue;
            };
            let closes = tokens.get(at + 1) == Some(&Punct(')'));
            if !closes && tokens.get(at + 1) != Some(&Punct(',')) {
                continue;
            }
            let mut pinned = None;
            if function == "json_array_length" {
                pinned = Some(JsonShape::Array);
            } else if function == "json_type" && closes {
                let mut next = at + 2;
                while tokens.get(next) == Some(&Punct('=')) {
                    next += 1;
                }
                if next > at + 2 {
                    pinned = match tokens.get(next) {
                        Some(Text(kind)) if kind.eq_ignore_ascii_case("array") => {
                            Some(JsonShape::Array)
                        }
                        Some(Text(kind)) if kind.eq_ignore_ascii_case("object") => {
                            Some(JsonShape::Object)
                        }
                        _ => None,
                    };
                }
            }
            let entry = found
                .entry(column.to_ascii_lowercase())
                .or_insert(JsonShape::Any);
            if let Some(pinned) = pinned {
                *entry = pinned;
            }
        }
    }
    found
}

/// The live shape of one table or view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TableShape {
    pub table: String,
    pub columns: Vec<Column>,
}

impl TableShape {
    /// `None` when the table does not exist (`table_info` reports no columns).
    pub(crate) async fn load(
        conn: &cairn_db::storage::TrackedConnection,
        table: &str,
    ) -> DbResult<Option<Self>> {
        let mut rows = conn
            .query(
                &format!("PRAGMA table_info({})", quote_identifier(table)),
                (),
            )
            .await?;
        let mut columns = Vec::new();
        while let Some(row) = rows.next().await? {
            columns.push(Column {
                name: row.get::<String>(1)?,
                decl_type: row.get::<Option<String>>(2)?.unwrap_or_default(),
                not_null: row.get::<i64>(3)? != 0,
                default: row.get::<Option<String>>(4)?,
                pk: row.get::<i64>(5)?,
                json: None,
            });
        }
        drop(rows);
        if !columns.is_empty() {
            let mut rows = conn
                .query(
                    "SELECT sql FROM sqlite_schema
                     WHERE lower(tbl_name) = lower(?1) AND type IN ('table', 'index', 'trigger')
                       AND sql IS NOT NULL",
                    [table],
                )
                .await?;
            let mut schema_sql = Vec::new();
            while let Some(row) = rows.next().await? {
                schema_sql.push(row.get::<String>(0)?);
            }
            let json = json_columns(table, &schema_sql);
            for column in &mut columns {
                column.json = json.get(&column.name.to_ascii_lowercase()).copied();
            }
        }
        Ok((!columns.is_empty()).then(|| Self {
            table: table.to_string(),
            columns,
        }))
    }

    /// The primary-key column, only when exactly one column forms the key. A
    /// composite key and an absent one (a view, or a rowid table that declared
    /// none) both answer `None`: those rows have no URI.
    pub(crate) fn primary_key(&self) -> Option<&Column> {
        let mut keys = self.columns.iter().filter(|column| column.pk > 0);
        let first = keys.next()?;
        keys.next().is_none().then_some(first)
    }

    /// A column by name. SQLite identifiers are case-insensitive, so the match
    /// is too; the returned column carries the declared spelling.
    pub(crate) fn column(&self, name: &str) -> Option<&Column> {
        self.columns
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(name))
    }

    /// The column a name the table does not have can only mean: a thread
    /// starter table's fixed alias (`body` for `journal.note`), or the one
    /// column within two edits of it. `None` when it could mean none or several.
    pub(crate) fn mapped_column(&self, name: &str) -> Option<&Column> {
        let folded = cairn_common::adjustment::fold(name);
        let aliased = STARTER_COLUMN_ALIASES
            .iter()
            .find(|(table, aliases, _)| {
                self.table.eq_ignore_ascii_case(table) && aliases.contains(&folded.as_str())
            })
            .and_then(|(_, _, column)| self.column(column));
        aliased.or_else(|| {
            let names: Vec<&str> = self.columns.iter().map(|c| c.name.as_str()).collect();
            unique_nearest(name, &names).and_then(|meant| self.column(meant))
        })
    }

    /// `id, problem, created_at` — for refusals that name the table's columns.
    pub(crate) fn column_names(&self) -> String {
        self.columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// True when the column is the table's single `INTEGER PRIMARY KEY`, the
    /// rowid alias SQLite fills itself on insert.
    pub(crate) fn is_rowid_alias(&self, column: &Column) -> bool {
        self.primary_key().is_some_and(|pk| {
            pk.name == column.name && pk.decl_type.eq_ignore_ascii_case("INTEGER")
        })
    }

    /// True when an insert must name this column: not null with no default,
    /// or the addressing primary key unless SQLite generates it.
    pub(crate) fn required_for_insert(&self, column: &Column) -> bool {
        if self.is_rowid_alias(column) {
            return false;
        }
        let addressing_key = self.primary_key().is_some_and(|pk| pk.name == column.name);
        (column.not_null || addressing_key) && column.default.is_none()
    }
}

/// Load a table's shape inside a read-only read.
pub(crate) async fn load_shape(db: &LocalDb, table: &str) -> DbResult<Option<TableShape>> {
    let table = table.to_string();
    db.read(move |conn| {
        Box::pin(async move {
            enter_query_only(conn).await;
            TableShape::load(conn, &table).await
        })
    })
    .await
}

/// Coerce query-string text to the value SQLite's column affinity would store
/// for it, so a filter or a URI's primary key compares as the column's own
/// type (`7` against an INTEGER key) whatever the engine's comparison rules.
///
/// The affinity rules are SQLite's, in its order: a declared type containing
/// INT is INTEGER; CHAR, CLOB or TEXT is TEXT; BLOB or no type stores the value
/// as given (here, text); REAL, FLOA or DOUB is REAL; anything else is NUMERIC.
/// Text that does not parse as the affinity's number stays text, as SQLite
/// would store it.
pub(crate) fn coerce_for_column(decl_type: &str, text: &str) -> Value {
    let declared = decl_type.to_ascii_uppercase();
    let integer = || text.parse::<i64>().ok().map(Value::Integer);
    let real = || {
        text.parse::<f64>()
            .ok()
            .filter(|value| value.is_finite())
            .map(Value::Real)
    };
    let as_text = || Value::Text(text.to_string());
    if declared.contains("INT") {
        integer().unwrap_or_else(as_text)
    } else if ["CHAR", "CLOB", "TEXT"]
        .iter()
        .any(|marker| declared.contains(marker))
        || declared.contains("BLOB")
        || declared.is_empty()
    {
        as_text()
    } else if ["REAL", "FLOA", "DOUB"]
        .iter()
        .any(|marker| declared.contains(marker))
    {
        real().unwrap_or_else(as_text)
    } else {
        integer().or_else(real).unwrap_or_else(as_text)
    }
}

/// True for a declared type SQLite gives no affinity (BLOB, or no type at
/// all). Such a column stores each value with the type it was written with.
fn has_no_affinity(decl_type: &str) -> bool {
    let declared = decl_type.to_ascii_uppercase();
    // SQLite's order: INT, then CHAR/CLOB/TEXT, are decided before BLOB.
    let earlier = ["INT", "CHAR", "CLOB", "TEXT"]
        .iter()
        .any(|marker| declared.contains(marker));
    declared.is_empty() || (declared.contains("BLOB") && !earlier)
}

/// The values query-string text is compared against to match what a column
/// holds. A column with an affinity holds the coerced form only. A column with
/// none may hold `7` as an integer or as text, depending on how it was
/// written, and text from a URI has no type of its own, so text that is a
/// number's canonical spelling (the one [`pk_segment`] writes) matches either
/// reading: both are returned. `007` is no number's canonical spelling, so it
/// matches as text only. A table holding both the integer 7 and the text `7`
/// as distinct keys is the one case these readings cannot tell apart.
pub(crate) fn match_values(decl_type: &str, text: &str) -> Vec<Value> {
    if !has_no_affinity(decl_type) {
        return vec![coerce_for_column(decl_type, text)];
    }
    let number = text
        .parse::<i64>()
        .ok()
        .map(Value::Integer)
        .or_else(|| {
            text.parse::<f64>()
                .ok()
                .filter(|value| value.is_finite())
                .map(Value::Real)
        })
        .filter(|number| pk_segment(number).as_deref() == Some(text));
    let text = Value::Text(text.to_string());
    match number {
        Some(number) => vec![number, text],
        None => vec![text],
    }
}

/// `"col" = ?` for one candidate value, `"col" IN (?, ?)` for several: the one
/// equality every filter and key comparison is written with.
fn equality_sql(column: &str, candidates: &[Value]) -> String {
    if candidates.len() == 1 {
        format!("{} = ?", quote_identifier(column))
    } else {
        format!(
            "{} IN ({})",
            quote_identifier(column),
            vec!["?"; candidates.len()].join(", ")
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RowFormat {
    Markdown,
    Json,
}

fn parse_format(params: &[QueryParam]) -> Result<RowFormat, String> {
    match find_query_value(params, "format") {
        None => Ok(RowFormat::Markdown),
        Some("json") => Ok(RowFormat::Json),
        Some(value) => Err(format!(
            "Invalid value for query parameter 'format': {value} (accepted: json; omit format for a markdown table)"
        )),
    }
}

/// The word a `where=` value spells to mean SQL NULL: `COL=null` is `IS NULL`
/// and `COL!=null` is `IS NOT NULL`. A text column holding the four letters
/// `null` is matched through `?sql=`.
pub(crate) const NULL_WORD: &str = "null";

/// The `where=` forms, for refusals and the affordance.
pub(crate) const WHERE_FORMS: &str =
    "COL=VALUE, COL!=VALUE, COL=null or COL!=null (repeatable, ANDed; LIKE and ranges stay in ?sql=)";

/// The names agents reach for in place of a thread starter table's text
/// column, as `(table, folded aliases, column)`. A thread database's `journal`
/// and `headlines` are always the starter tables (a colliding table of the
/// thread's own is moved aside on open), and the alias applies only when the
/// table has the column, so another store's table of the same name is never
/// misread.
const STARTER_COLUMN_ALIASES: &[(&str, &[&str], &str)] = &[
    (
        "journal",
        &["body", "text", "content", "summary", "entry"],
        "note",
    ),
    ("headlines", &["text", "headline"], "line"),
];

/// Why a payload key was written to a column of another name.
const COLUMN_MAPPED: &str =
    "the table has no column of that name, and this is the one column it can mean";

pub(crate) fn no_column(shape: &TableShape, name: &str) -> String {
    let names: Vec<&str> = shape.columns.iter().map(|c| c.name.as_str()).collect();
    let hint = nearest(name, &names)
        .map(|meant| format!("did you mean `{meant}`? "))
        .unwrap_or_default();
    format!(
        "`{}` has no column `{name}`; {hint}its columns are: {}",
        shape.table,
        shape.column_names()
    )
}

/// The most characters a headline's `line` holds; the starter table's CHECK.
pub(crate) const HEADLINE_LINE_MAX: usize = 250;

const HEADLINE_SHORTENED: &str =
    "a headline line holds at most 250 characters; patch the row's `line` to word it yourself";

/// `text`, trimmed, cut at the last word boundary that leaves room for an
/// ellipsis within `max` characters.
fn shorten_at_word(text: &str, max: usize) -> String {
    let text = text.trim();
    if text.chars().count() <= max {
        return text.to_string();
    }
    let budget: String = text.chars().take(max - 1).collect();
    let cut = match budget.rfind(char::is_whitespace) {
        Some(at) if !budget[..at].trim().is_empty() => &budget[..at],
        _ => budget.as_str(),
    };
    format!("{}\u{2026}", cut.trim_end())
}

/// A headline `line` too long for the starter table's CHECK is shortened
/// rather than refused: the line is a pointer at its `ref`, so a shortened
/// line still does its job, and the row can be patched to reword it.
fn fit_headline_line(
    shape: &TableShape,
    columns: &mut [(String, Value)],
    location: &str,
    adjustments: &mut Vec<Adjustment>,
) {
    if !shape.table.eq_ignore_ascii_case("headlines") {
        return;
    }
    for (name, value) in columns.iter_mut() {
        let Value::Text(text) = value else { continue };
        // Measured as the CHECK measures it: SQLite's one-argument trim()
        // strips spaces only, so newline or tab padding counts.
        let length = text.trim_matches(' ').chars().count();
        if name != "line" || length <= HEADLINE_LINE_MAX {
            continue;
        }
        // Every kind of surrounding whitespace goes, so what is stored passes
        // the CHECK however it was padded.
        *text = shorten_at_word(text, HEADLINE_LINE_MAX);
        adjustments.push(Adjustment::new(
            format!("{location}.line"),
            format!("{length} characters"),
            format!(
                "{} characters, trimmed and cut at a word boundary",
                text.chars().count()
            ),
            HEADLINE_SHORTENED,
        ));
    }
}

/// A quoted value for a refusal, cut so a long one cannot bury the fix.
fn quoted_excerpt(text: &str) -> String {
    const MAX_CHARS: usize = 80;
    if text.chars().count() <= MAX_CHARS {
        format!("{text:?}")
    } else {
        let cut: String = text.chars().take(MAX_CHARS).collect();
        format!("{cut:?}…")
    }
}

/// Refuse a value a JSON column cannot hold. A plain string is never split or
/// wrapped into JSON: `"a b"` could be one element or two, so the writer says
/// which.
fn check_json_value(
    shape: &TableShape,
    column: &Column,
    value: &serde_json::Value,
) -> Result<(), String> {
    let Some(json) = column.json else {
        return Ok(());
    };
    let got = match value {
        serde_json::Value::Null => return Ok(()),
        serde_json::Value::String(text) => match serde_json::from_str::<serde_json::Value>(text) {
            Err(_) => format!(
                "the plain string {}, which is not JSON",
                quoted_excerpt(text)
            ),
            Ok(parsed) if json.admits(&parsed) => return Ok(()),
            Ok(_) => format!("the string {}", quoted_excerpt(text)),
        },
        other if json.admits(other) => return Ok(()),
        other => other.to_string(),
    };
    Err(format!(
        "`{table}.{name}` holds {described}; got {got}; send `{name}: {example}`",
        table = shape.table,
        name = column.name,
        described = json.described(),
        example = json.example(),
    ))
}

/// Why an engine `malformed JSON` failure on `shape` most likely happened. The
/// engine does not name the column, and a SQL statement's values cannot be
/// tied to columns without parsing it, so this names the table's JSON columns
/// as the likely cause rather than as the fact. `None` when the schema reads
/// no column as JSON.
pub(crate) fn malformed_json_hint(shape: &TableShape) -> Option<String> {
    let columns: Vec<String> = shape
        .columns
        .iter()
        .filter_map(|column| {
            column
                .json
                .map(|json| format!("`{}` ({})", column.name, json.described()))
        })
        .collect();
    if columns.is_empty() {
        return None;
    }
    Some(format!(
        "`{}` reads {} as JSON, so a value written there is likely not JSON; write it as JSON text such as '[\"…\"]', not a plain string",
        shape.table,
        columns.join(", ")
    ))
}

/// One `where=` term, its column in declared spelling. The same terms scope a
/// collection read and a collection patch or delete, so a write reaches
/// exactly the rows the same filter reads.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Filter {
    /// `COL=VALUE`: the column holds one of the candidates; see
    /// [`match_values`] for why there may be two.
    Eq(String, Vec<Value>),
    /// `COL!=VALUE`: the column holds none of the candidates. A null is no
    /// value, so a row whose column is null matches, where SQL's bare `!=`
    /// would silently drop it.
    Ne(String, Vec<Value>),
    /// `COL=null`.
    IsNull(String),
    /// `COL!=null`.
    NotNull(String),
}

impl Filter {
    /// Parse one `where` value, split on its first `=`; a `!` ending the
    /// column name negates it.
    fn parse(text: &str, shape: &TableShape) -> Result<Self, String> {
        let (left, value) = text
            .split_once('=')
            .ok_or_else(|| format!("where takes {WHERE_FORMS}; got '{text}'"))?;
        let (name, negated) = match left.strip_suffix('!') {
            Some(name) => (name, true),
            None => (left, false),
        };
        let column = shape.column(name).ok_or_else(|| no_column(shape, name))?;
        let name = column.name.clone();
        Ok(match (negated, value == NULL_WORD) {
            (false, true) => Self::IsNull(name),
            (true, true) => Self::NotNull(name),
            (false, false) => Self::Eq(name, match_values(&column.decl_type, value)),
            (true, false) => Self::Ne(name, match_values(&column.decl_type, value)),
        })
    }

    fn sql(&self) -> String {
        match self {
            Self::Eq(column, candidates) => equality_sql(column, candidates),
            Self::Ne(column, candidates) => format!(
                "({} IS NULL OR NOT ({}))",
                quote_identifier(column),
                equality_sql(column, candidates)
            ),
            Self::IsNull(column) => format!("{} IS NULL", quote_identifier(column)),
            Self::NotNull(column) => format!("{} IS NOT NULL", quote_identifier(column)),
        }
    }

    fn values(&self) -> &[Value] {
        match self {
            Self::Eq(_, candidates) | Self::Ne(_, candidates) => candidates,
            Self::IsNull(_) | Self::NotNull(_) => &[],
        }
    }

    /// `problem = two-sum`, `release is null`, for headers and summaries.
    fn describe(&self) -> String {
        // The last candidate is always the text as given.
        let shown = |candidates: &[Value]| {
            render_sql_value(
                candidates.last().cloned().unwrap_or(Value::Null),
                ReadLimits::Whole,
            )
        };
        match self {
            Self::Eq(column, candidates) => format!("{column} = {}", shown(candidates)),
            Self::Ne(column, candidates) => format!("{column} != {}", shown(candidates)),
            Self::IsNull(column) => format!("{column} is null"),
            Self::NotNull(column) => format!("{column} is not null"),
        }
    }
}

/// Every `where` occurrence of `params`, parsed against the shape.
fn parse_filters(params: &[QueryParam], shape: &TableShape) -> Result<Vec<Filter>, String> {
    params
        .iter()
        .filter(|param| param.key == "where")
        .map(|param| Filter::parse(&param.value, shape))
        .collect()
}

/// ` WHERE a = ? AND b IS NULL` and its bindings; empty for no filters.
pub(crate) fn where_sql(filters: &[Filter]) -> (String, Vec<Value>) {
    if filters.is_empty() {
        return (String::new(), Vec::new());
    }
    let terms: Vec<String> = filters.iter().map(Filter::sql).collect();
    (
        format!(" WHERE {}", terms.join(" AND ")),
        filters
            .iter()
            .flat_map(|filter| filter.values().iter().cloned())
            .collect(),
    )
}

/// `SELECT COUNT(*) FROM t WHERE …` and its bindings: every row `filters`
/// match, however many, never a window of them.
fn count_sql(shape: &TableShape, filters: &[Filter]) -> (String, Vec<Value>) {
    let (where_sql, values) = where_sql(filters);
    (
        format!(
            "SELECT COUNT(*) FROM {}{where_sql}",
            quote_identifier(&shape.table)
        ),
        values,
    )
}

/// The one value a `COUNT(*)` statement returns.
async fn run_count(
    conn: &cairn_db::storage::TrackedConnection,
    sql: &str,
    values: Vec<Value>,
) -> DbResult<usize> {
    let mut count = conn.query(sql, values).await?;
    Ok(match count.next().await? {
        Some(row) => row.get::<i64>(0)?.max(0) as usize,
        None => 0,
    })
}

/// How many rows of `table` match `terms`, each one `where=` value of the row
/// grammar (`COL=VALUE`, `COL!=VALUE`, `COL=null`, `COL!=null`), ANDed. The
/// count runs in the query-only read path, fetches no row, and covers every
/// matching row. `Ok(None)` when the store holds no such table; an unknown
/// column or a malformed term is an error naming it.
pub(crate) async fn count_matching_rows(
    db: &LocalDb,
    table: &str,
    terms: &[String],
) -> Result<Option<usize>, String> {
    if table == RESERVED_TABLE_SEGMENT {
        return Err(reserved_table_segment_refusal("the thread database"));
    }
    let Some(shape) = load_shape(db, table)
        .await
        .map_err(|error| format!("Failed to inspect table `{table}`: {error}"))?
    else {
        return Ok(None);
    };
    let filters = terms
        .iter()
        .map(|term| Filter::parse(term, &shape))
        .collect::<Result<Vec<_>, _>>()?;
    let (sql, values) = count_sql(&shape, &filters);
    db.read(move |conn| {
        Box::pin(async move {
            enter_query_only(conn).await;
            run_count(conn, &sql, values).await
        })
    })
    .await
    .map(Some)
    .map_err(|error| format!("Counting `{table}` failed: {error}"))
}

/// ` where problem = two-sum and release is null`, or empty.
pub(crate) fn describe_filters(filters: &[Filter]) -> String {
    if filters.is_empty() {
        return String::new();
    }
    let terms: Vec<String> = filters.iter().map(Filter::describe).collect();
    format!(" where {}", terms.join(" and "))
}

/// The refusal for a collection patch or delete that names no rows. A write
/// to every row is never implied by a missing filter.
pub(crate) fn collection_write_needs_where(collection: &str, mode: &str) -> String {
    format!(
        "A {mode} of the collection {collection} names the rows it changes with where= in the target: \
         {collection}?where=COLUMN=VALUE ({WHERE_FORMS}). Nothing was written: one row is \
         {collection}/<pk>, and a whole-table write is SQL, a patch of the database root with payload.sql."
    )
}

/// The filters scoping a collection patch or delete, from its target's query:
/// only `where`, and at least one of it.
pub(crate) fn parse_write_filters(
    params: &[QueryParam],
    shape: &TableShape,
    collection: &str,
    mode: &str,
) -> Result<Vec<Filter>, String> {
    if let Some(unsupported) = params.iter().find(|param| param.key != "where") {
        return Err(format!(
            "Unsupported query parameter '{}' for a {mode} of {collection} (accepted: where)",
            unsupported.key
        ));
    }
    let filters = parse_filters(params, shape)?;
    if filters.is_empty() {
        return Err(collection_write_needs_where(collection, mode));
    }
    Ok(filters)
}

/// A collection read's filters, order and window, resolved against the shape.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RowQuery {
    /// The `where=` terms, ANDed.
    pub filters: Vec<Filter>,
    /// `(column, descending)`.
    pub order: Option<(String, bool)>,
    pub offset: usize,
    /// `None`: every matching row past `offset`.
    pub limit: Option<usize>,
    pub format: RowFormat,
}

impl RowQuery {
    /// Parse a collection's query keys. Every `where` occurrence counts (they
    /// AND), each split on its first `=`; an unknown column, an unknown key, or
    /// a malformed value is refused rather than ignored.
    pub(crate) fn parse(
        params: &[QueryParam],
        shape: &TableShape,
        collection_uri: &str,
        limits: ReadLimits,
    ) -> Result<Self, String> {
        if let Some(unsupported) = params.iter().find(|param| {
            !matches!(
                param.key.as_str(),
                "where" | "order" | "offset" | "limit" | "format"
            )
        }) {
            return Err(format!(
                "Unsupported query parameter '{}' for {collection_uri} (accepted: where, order, offset, limit, format)",
                unsupported.key
            ));
        }
        let filters = parse_filters(params, shape)?;
        let order = match find_query_value(params, "order") {
            None => None,
            Some(value) => {
                let (name, descending) = match value.strip_prefix('-') {
                    Some(name) => (name, true),
                    None => (value, false),
                };
                let column = shape.column(name).ok_or_else(|| no_column(shape, name))?;
                Some((column.name.clone(), descending))
            }
        };
        let offset = find_query_value(params, "offset").map_or(Ok(0), |value| {
            value
                .parse::<usize>()
                .map_err(|_| format!("Invalid integer for query parameter 'offset': {value}"))
        })?;
        Ok(Self {
            filters,
            order,
            offset,
            limit: limits.parse_limit(params, DB_SQL_DEFAULT_LIMIT, Some(DB_SQL_MAX_LIMIT))?,
            format: parse_format(params)?,
        })
    }

    fn where_clause(&self) -> (String, Vec<Value>) {
        where_sql(&self.filters)
    }

    /// The requested order, then the primary key ascending as the tie-breaker
    /// that keeps paging stable. Without a single-column key and without a
    /// requested order, the order is unspecified.
    fn order_clause(&self, shape: &TableShape) -> String {
        let mut terms = Vec::new();
        if let Some((column, descending)) = &self.order {
            terms.push(format!(
                "{} {}",
                quote_identifier(column),
                if *descending { "DESC" } else { "ASC" }
            ));
        }
        if let Some(pk) = shape.primary_key() {
            if self
                .order
                .as_ref()
                .is_none_or(|(column, _)| *column != pk.name)
            {
                terms.push(format!("{} ASC", quote_identifier(&pk.name)));
            }
        }
        if terms.is_empty() {
            String::new()
        } else {
            format!(" ORDER BY {}", terms.join(", "))
        }
    }

    /// `SELECT * … WHERE … ORDER BY … LIMIT ? OFFSET ?` with its bindings.
    pub(crate) fn select_page_sql(&self, shape: &TableShape) -> (String, Vec<Value>) {
        let (where_sql, mut values) = self.where_clause();
        let sql = format!(
            "SELECT * FROM {}{where_sql}{} LIMIT ? OFFSET ?",
            quote_identifier(&shape.table),
            self.order_clause(shape)
        );
        values.push(Value::Integer(sql_limit(self.limit)));
        values.push(Value::Integer(sql_offset(self.offset)));
        (sql, values)
    }

    /// `SELECT COUNT(*)` under the same filters.
    pub(crate) fn count_sql(&self, shape: &TableShape) -> (String, Vec<Value>) {
        count_sql(shape, &self.filters)
    }

    /// ` where problem = two-sum and lang = rust`, for the page header.
    fn describe_filters(&self) -> String {
        describe_filters(&self.filters)
    }
}

/// `WHERE pk = ?` (or `IN (?, ?)` for a key without affinity) and its values.
fn key_match(pk: &Column, pk_text: &str) -> (String, Vec<Value>) {
    let candidates = match_values(&pk.decl_type, pk_text);
    (
        format!(" WHERE {}", equality_sql(&pk.name, &candidates)),
        candidates,
    )
}

/// `SELECT * FROM t WHERE pk = ?`, the pk matched as [`match_values`] says.
pub(crate) fn select_row_sql(
    shape: &TableShape,
    pk: &Column,
    pk_text: &str,
) -> (String, Vec<Value>) {
    let (where_sql, values) = key_match(pk, pk_text);
    (
        format!(
            "SELECT * FROM {}{where_sql}",
            quote_identifier(&shape.table)
        ),
        values,
    )
}

/// A JSON payload value as the SQL value it binds to: the one mapping for
/// `?sql=` params and structured row payloads alike. Booleans bind as 0/1;
/// an array or object binds as its JSON text, which is what a JSON column
/// (the journal's `refs`) stores, so `refs:["cairn://…"]` needs no
/// hand-encoding.
pub(crate) fn sql_param(value: &serde_json::Value) -> Result<Value, String> {
    Ok(match value {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(value) => Value::Integer(i64::from(*value)),
        serde_json::Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                Value::Integer(value)
            } else if let Some(value) = value.as_u64().and_then(|value| i64::try_from(value).ok()) {
                Value::Integer(value)
            } else if let Some(value) = value.as_f64() {
                Value::Real(value)
            } else {
                return Err("a number SQLite cannot represent".into());
            }
        }
        serde_json::Value::String(value) => Value::Text(value.clone()),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            Value::Text(value.to_string())
        }
    })
}

#[cfg(test)]
mod sql_param_tests {
    use super::*;

    #[test]
    fn arrays_and_objects_bind_as_their_json_text() {
        assert_eq!(
            sql_param(&serde_json::json!(["cairn://p/cairn/1"])).unwrap(),
            Value::Text(r#"["cairn://p/cairn/1"]"#.into())
        );
        assert_eq!(
            sql_param(&serde_json::json!(true)).unwrap(),
            Value::Integer(1)
        );
    }
}

/// Which columns a structured payload may name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PayloadUse {
    /// Any column, the primary key included.
    Insert,
    /// Any column but the primary key, which is the row's address.
    Update,
}

/// Close a structured payload (a column map) against the live shape: every key
/// must name a column, values must be scalars, and an update may not name the
/// primary key. Returns `(column, value)` pairs in declared column spelling.
///
/// A key the table does not have is written to the one column it can mean
/// ([`TableShape::mapped_column`]) and the mapping recorded in `adjustments`
/// at `location`; a key that could mean none or several is refused, as is a
/// payload whose keys name one column twice. A headline line too long for the
/// table is shortened ([`fit_headline_line`]).
pub(crate) fn payload_columns(
    shape: &TableShape,
    payload: &serde_json::Map<String, serde_json::Value>,
    use_: PayloadUse,
    location: &str,
    adjustments: &mut Vec<Adjustment>,
) -> Result<Vec<(String, Value)>, String> {
    let mut columns: Vec<(String, Value)> = Vec::with_capacity(payload.len());
    let mut mapped = Vec::new();
    let mut named_by: Vec<(&str, &str)> = Vec::new();
    for (key, value) in payload {
        let column = match shape.column(key) {
            Some(column) => column,
            None => {
                let column = shape
                    .mapped_column(key)
                    .ok_or_else(|| no_column(shape, key))?;
                mapped.push(Adjustment::new(
                    location,
                    format!("`{key}`"),
                    format!("column `{}`", column.name),
                    COLUMN_MAPPED,
                ));
                column
            }
        };
        if let Some((_, first)) = named_by.iter().find(|(name, _)| *name == column.name) {
            return Err(format!(
                "payload keys `{first}` and `{key}` both name `{}`.`{}`; keep one",
                shape.table, column.name
            ));
        }
        named_by.push((column.name.as_str(), key.as_str()));
        if use_ == PayloadUse::Update
            && shape.primary_key().is_some_and(|pk| pk.name == column.name)
        {
            return Err(format!(
                "`{}` is the primary key, the row's address, so it cannot be patched; delete the row and append it again to re-key it",
                column.name
            ));
        }
        check_json_value(shape, column, value)?;
        let value = sql_param(value).map_err(|error| format!("payload.{key}: {error}"))?;
        columns.push((column.name.clone(), value));
    }
    adjustments.extend(mapped);
    fit_headline_line(shape, &mut columns, location, adjustments);
    Ok(columns)
}

/// The payload keys of an in-place text edit. In an edit they are operations,
/// never column names.
const TEXT_EDIT_KEYS: [&str; 4] = ["old_string", "new_string", "field", "replace_all"];

/// True for a declared type SQLite gives TEXT affinity: CHAR, CLOB or TEXT,
/// decided after INT.
fn has_text_affinity(decl_type: &str) -> bool {
    let declared = decl_type.to_ascii_uppercase();
    !declared.contains("INT")
        && ["CHAR", "CLOB", "TEXT"]
            .iter()
            .any(|marker| declared.contains(marker))
}

/// The columns an in-place text edit may default to: every non-key column
/// with TEXT affinity.
fn text_columns(shape: &TableShape) -> Vec<&Column> {
    shape
        .columns
        .iter()
        .filter(|column| column.pk == 0 && has_text_affinity(&column.decl_type))
        .collect()
}

fn text_column_list(shape: &TableShape) -> String {
    let names: Vec<&str> = text_columns(shape)
        .into_iter()
        .map(|column| column.name.as_str())
        .collect();
    if names.is_empty() {
        "(none)".to_string()
    } else {
        names.join(", ")
    }
}

/// Whether a row payload is an in-place text edit rather than a column map: it
/// carries `old_string` and the table has no column of that name. A table that
/// really has such a column keeps reading the payload as a column map.
pub(crate) fn is_text_edit(
    shape: &TableShape,
    payload: &serde_json::Map<String, serde_json::Value>,
) -> bool {
    payload.contains_key("old_string") && shape.column("old_string").is_none()
}

/// A row patch's in-place text edit, `{old_string, new_string, field?,
/// replace_all?}`, on one column, beside any whole column values the payload
/// also carries. `column` is `None` when no `field` was named and the table
/// has several text columns: the row's text decides it ([`search_text_columns`]).
struct RowTextEdit {
    column: Option<String>,
    old: String,
    new: String,
    replace_all: bool,
    rest: serde_json::Map<String, serde_json::Value>,
}

/// Parse the edit [`is_text_edit`] recognized. `field` names the column; without
/// it the table's only non-key TEXT column is meant, or, when it has several,
/// whichever one the row's text shows old_string in.
fn parse_row_text_edit(
    shape: &TableShape,
    payload: &serde_json::Map<String, serde_json::Value>,
) -> Result<RowTextEdit, String> {
    let whole = serde_json::Value::Object(payload.clone());
    let edit = TextReplacement::from_payload(&whole)?.ok_or_else(|| {
        "a text replacement sends {old_string, new_string, field?, replace_all?}".to_string()
    })?;
    let column = match payload.get("field") {
        None | Some(serde_json::Value::Null) => match text_columns(shape).as_slice() {
            [] => {
                return Err(format!(
                    "`{}` has no text column for old_string/new_string to edit; patch a column's whole value instead",
                    shape.table
                ))
            }
            [only] => Some(*only),
            _ => None,
        },
        Some(serde_json::Value::String(name)) => {
            let column = shape.column(name).ok_or_else(|| {
                format!(
                    "`{}` has no column `{name}` for payload.field; its text columns are: {}",
                    shape.table,
                    text_column_list(shape)
                )
            })?;
            if column.pk > 0 {
                return Err(format!(
                    "`{}` is the primary key, the row's address, so it cannot be edited; its text columns are: {}",
                    column.name,
                    text_column_list(shape)
                ));
            }
            if !has_text_affinity(&column.decl_type) && !has_no_affinity(&column.decl_type) {
                return Err(format!(
                    "`{}`.`{}` is {}, not text, so old_string/new_string cannot edit it; its text columns are: {}",
                    shape.table,
                    column.name,
                    column.decl_type,
                    text_column_list(shape)
                ));
            }
            Some(column)
        }
        Some(_) => return Err("payload.field must be a string naming a text column".to_string()),
    };
    let mut rest = payload.clone();
    for key in TEXT_EDIT_KEYS {
        rest.remove(key);
    }
    if let Some(column) = column {
        refuse_whole_value_beside_edit(shape, &rest, &column.name)?;
    }
    Ok(RowTextEdit {
        column: column.map(|column| column.name.clone()),
        old: edit.old.to_string(),
        new: edit.new.to_string(),
        replace_all: edit.replace_all,
        rest,
    })
}

/// Refuse a payload that both edits `column` in place and sets its whole value:
/// the two disagree about what the column ends up holding.
fn refuse_whole_value_beside_edit(
    shape: &TableShape,
    rest: &serde_json::Map<String, serde_json::Value>,
    column: &str,
) -> Result<(), String> {
    match rest.keys().find(|key| {
        shape
            .column(key)
            .or_else(|| shape.mapped_column(key))
            .is_some_and(|named| named.name == column)
    }) {
        Some(key) => Err(format!(
            "payload.{key} cannot be combined with old_string/new_string editing `{column}`; send the whole value OR one targeted text replacement"
        )),
        None => Ok(()),
    }
}

/// Choose the column an edit with no `field` was aimed at, among a row's text
/// columns (`None` for a null or non-text value), and apply the edit there.
/// The request has one meaning only when old_string occurs in exactly one
/// column; otherwise the refusal names where it matched, or every column
/// searched when it matched nowhere.
fn search_text_columns(
    table: &str,
    edit: TextReplacement<'_>,
    texts: &[(String, Option<String>)],
) -> Result<(String, String), String> {
    let found: Vec<(&str, &str)> = texts
        .iter()
        .filter_map(|(column, text)| Some((column.as_str(), text.as_deref()?)))
        .filter(|(_, text)| edit.occurs_in(text))
        .collect();
    match found.as_slice() {
        [(column, text)] => Ok((column.to_string(), edit.apply(text)?)),
        [] => {
            let sample = texts
                .iter()
                .find_map(|(_, text)| text.as_deref())
                .unwrap_or_default();
            let miss = edit
                .apply(sample)
                .err()
                .unwrap_or_else(|| "old_string not found".to_string());
            let searched: Vec<&str> = texts.iter().map(|(column, _)| column.as_str()).collect();
            Err(format!(
                "{miss}\nSearched every text column of `{table}`: {}",
                searched.join(", ")
            ))
        }
        [(first, _), ..] => {
            let matched: Vec<&str> = found.iter().map(|(column, _)| *column).collect();
            Err(format!(
                "old_string occurs in more than one column of `{table}`: {}. Name the one to edit with payload.field, e.g. field:\"{first}\"",
                matched.join(", ")
            ))
        }
    }
}

/// Resolve a row patch into the column map it amounts to. A column map is
/// returned as given. An in-place text edit reads the row's current text,
/// applies the edit through [`TextReplacement`] (the one replacement issues
/// and artifacts use), and returns the payload's other columns plus the edited
/// column's whole new value, so [`payload_columns`] checks it like any patch.
/// A column chosen by searching the row's text is reported in `adjustments`.
pub(crate) async fn resolve_row_patch(
    db: &LocalDb,
    shape: &TableShape,
    pk: &Column,
    pk_text: &str,
    row_uri: &str,
    payload: serde_json::Map<String, serde_json::Value>,
    adjustments: &mut Vec<Adjustment>,
) -> Result<serde_json::Map<String, serde_json::Value>, String> {
    if !is_text_edit(shape, &payload) {
        return Ok(payload);
    }
    let edit = parse_row_text_edit(shape, &payload)?;
    let searched: Vec<String> = match &edit.column {
        Some(column) => vec![column.clone()],
        None => text_columns(shape)
            .into_iter()
            .map(|column| column.name.clone())
            .collect(),
    };
    let (where_sql, values) = key_match(pk, pk_text);
    let sql = format!(
        "SELECT {} FROM {}{where_sql}",
        quoted_list(searched.iter().map(String::as_str)),
        quote_identifier(&shape.table)
    );
    let fetched = db
        .read(move |conn| {
            Box::pin(async move {
                enter_query_only(conn).await;
                fetch(conn, &sql, values).await
            })
        })
        .await
        .map_err(|error| {
            format!(
                "Reading {row_uri} failed: {}",
                crate::threads::db_store::sanitize_error(error)
            )
        })?;
    let Some(row) = fetched.rows.first() else {
        return Err(format!("No row at {row_uri}"));
    };
    let replacement = TextReplacement {
        old: &edit.old,
        new: &edit.new,
        replace_all: edit.replace_all,
    };
    let (column, replaced) = match edit.column {
        Some(column) => {
            let current = match row.first() {
                Some(Value::Text(text)) => text,
                Some(Value::Null) | None => {
                    return Err(format!(
                        "`{column}` is null on {row_uri}, so there is no text for old_string to match; patch its whole value: payload:{{{column}:\"...\"}}"
                    ))
                }
                Some(_) => {
                    return Err(format!(
                        "`{column}` holds a non-text value on {row_uri}, so old_string/new_string cannot edit it; patch its whole value"
                    ))
                }
            };
            let replaced = replacement.apply(current)?;
            (column, replaced)
        }
        None => {
            let texts: Vec<(String, Option<String>)> = searched
                .into_iter()
                .zip(row)
                .map(|(column, value)| match value {
                    Value::Text(text) => (column, Some(text.clone())),
                    _ => (column, None),
                })
                .collect();
            let (column, replaced) = search_text_columns(&shape.table, replacement, &texts)?;
            refuse_whole_value_beside_edit(shape, &edit.rest, &column)?;
            adjustments.push(Adjustment::new(
                "payload.field",
                "absent",
                format!("`{column}`"),
                "the only column containing old_string",
            ));
            (column, replaced)
        }
    };
    let mut columns = edit.rest;
    columns.insert(column, serde_json::Value::String(replaced));
    Ok(columns)
}

fn quoted_list<'a>(names: impl Iterator<Item = &'a str>) -> String {
    names.map(quote_identifier).collect::<Vec<_>>().join(", ")
}

/// `INSERT INTO t(cols) VALUES(?…) [RETURNING pk]`, or `DEFAULT VALUES` for an
/// empty map. `RETURNING` is added when the table has a single-column key, so
/// the reply can name the row whether the key was generated or supplied.
pub(crate) fn insert_sql(shape: &TableShape, columns: &[(String, Value)]) -> (String, Vec<Value>) {
    let table = quote_identifier(&shape.table);
    let mut sql = if columns.is_empty() {
        format!("INSERT INTO {table} DEFAULT VALUES")
    } else {
        format!(
            "INSERT INTO {table}({}) VALUES({})",
            quoted_list(columns.iter().map(|(name, _)| name.as_str())),
            vec!["?"; columns.len()].join(", ")
        )
    };
    if let Some(pk) = shape.primary_key() {
        sql.push_str(&format!(" RETURNING {}", quote_identifier(&pk.name)));
    }
    (
        sql,
        columns.iter().map(|(_, value)| value.clone()).collect(),
    )
}

/// `UPDATE t SET c = ?, … WHERE pk = ?`, the key matched as [`match_values`] says.
pub(crate) fn update_sql(
    shape: &TableShape,
    pk: &Column,
    pk_text: &str,
    columns: &[(String, Value)],
) -> (String, Vec<Value>) {
    let assignments: Vec<String> = columns
        .iter()
        .map(|(name, _)| format!("{} = ?", quote_identifier(name)))
        .collect();
    let (where_sql, key_values) = key_match(pk, pk_text);
    let mut values: Vec<Value> = columns.iter().map(|(_, value)| value.clone()).collect();
    values.extend(key_values);
    (
        format!(
            "UPDATE {} SET {}{where_sql}",
            quote_identifier(&shape.table),
            assignments.join(", ")
        ),
        values,
    )
}

/// `DELETE FROM t WHERE pk = ?`, the key matched as [`match_values`] says.
pub(crate) fn delete_sql(shape: &TableShape, pk: &Column, pk_text: &str) -> (String, Vec<Value>) {
    let (where_sql, values) = key_match(pk, pk_text);
    (
        format!("DELETE FROM {}{where_sql}", quote_identifier(&shape.table)),
        values,
    )
}

/// `UPDATE t SET c = ?, … WHERE <filters>`: a collection patch.
pub(crate) fn update_where_sql(
    shape: &TableShape,
    filters: &[Filter],
    columns: &[(String, Value)],
) -> (String, Vec<Value>) {
    let assignments: Vec<String> = columns
        .iter()
        .map(|(name, _)| format!("{} = ?", quote_identifier(name)))
        .collect();
    let (where_sql, filter_values) = where_sql(filters);
    let mut values: Vec<Value> = columns.iter().map(|(_, value)| value.clone()).collect();
    values.extend(filter_values);
    (
        format!(
            "UPDATE {} SET {}{where_sql}",
            quote_identifier(&shape.table),
            assignments.join(", ")
        ),
        values,
    )
}

/// `DELETE FROM t WHERE <filters>`: a collection delete.
pub(crate) fn delete_where_sql(shape: &TableShape, filters: &[Filter]) -> (String, Vec<Value>) {
    let (where_sql, values) = where_sql(filters);
    (
        format!("DELETE FROM {}{where_sql}", quote_identifier(&shape.table)),
        values,
    )
}

/// The columns forming the table's primary key, in key order; empty when it
/// declared none.
fn key_columns(shape: &TableShape) -> Vec<&Column> {
    let mut keys: Vec<&Column> = shape
        .columns
        .iter()
        .filter(|column| column.pk > 0)
        .collect();
    keys.sort_by_key(|column| column.pk);
    keys
}

/// `INSERT … ON CONFLICT(pk) DO UPDATE SET c = excluded.c, … [RETURNING pk]`.
///
/// On a key conflict only the row's given columns change; every column the
/// row leaves out keeps its stored value. That is the difference from
/// `INSERT OR REPLACE`, which deletes the old row (firing delete triggers) and
/// inserts one holding only the given columns. A row naming nothing but its
/// key still assigns the key to itself, so the statement returns the row on a
/// conflict and the reply can name it.
///
/// The row is still an insert first: SQLite checks NOT NULL before it looks
/// for the conflict, so an upsert row names every column an insert must,
/// even when its key exists. That is refused here by name rather than left to
/// the engine's constraint error.
pub(crate) fn upsert_sql(
    shape: &TableShape,
    columns: &[(String, Value)],
) -> Result<(String, Vec<Value>), String> {
    let keys = key_columns(shape);
    if keys.is_empty() {
        return Err(format!(
            "`{}` has no primary key, so upsert has no conflict to resolve; append without upsert, or write ON CONFLICT on a unique index through ?sql=",
            shape.table
        ));
    }
    if let Some(missing) = keys
        .iter()
        .find(|key| !columns.iter().any(|(name, _)| *name == key.name))
    {
        return Err(format!(
            "upsert matches a row by its primary key, so the row names `{}`",
            missing.name
        ));
    }
    if let Some(missing) = shape.columns.iter().find(|column| {
        shape.required_for_insert(column) && !columns.iter().any(|(name, _)| *name == column.name)
    }) {
        return Err(format!(
            "an upsert row is inserted first, so it names `{}` (NOT NULL without a default) even when its key exists: SQLite checks NOT NULL before the key conflict",
            missing.name
        ));
    }
    let mut assignments: Vec<String> = columns
        .iter()
        .filter(|(name, _)| !keys.iter().any(|key| key.name == *name))
        .map(|(name, _)| {
            let column = quote_identifier(name);
            format!("{column} = excluded.{column}")
        })
        .collect();
    if assignments.is_empty() {
        let key = quote_identifier(&keys[0].name);
        assignments.push(format!("{key} = excluded.{key}"));
    }
    let (insert, values) = insert_sql(
        &TableShape {
            table: shape.table.clone(),
            // No key here, so `insert_sql` adds no RETURNING of its own; it
            // belongs after the conflict clause.
            columns: Vec::new(),
        },
        columns,
    );
    let mut sql = format!(
        "{insert} ON CONFLICT({}) DO UPDATE SET {}",
        quoted_list(keys.iter().map(|key| key.name.as_str())),
        assignments.join(", ")
    );
    if let Some(pk) = shape.primary_key() {
        sql.push_str(&format!(" RETURNING {}", quote_identifier(&pk.name)));
    }
    Ok((sql, values))
}

/// The most rows one `append` inserts: the same cap a collection read's
/// `limit` has.
pub(crate) const APPEND_ROWS_MAX: usize = DB_SQL_MAX_LIMIT;

/// The append payload key holding several rows.
pub(crate) const ROWS_KEY: &str = "rows";
/// The append payload key that turns a key conflict into an update.
pub(crate) const UPSERT_KEY: &str = "upsert";

/// An append's rows, closed against the live shape.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AppendRows {
    /// Each row's `(column, value)` pairs, in payload order.
    pub rows: Vec<Vec<(String, Value)>>,
    /// The payload was `{rows:[...]}`: the reply names every row, and a
    /// refusal names the row's index.
    pub bulk: bool,
    pub upsert: bool,
    /// What was changed on the way in: mapped column names, shortened lines.
    pub adjustments: Vec<Adjustment>,
}

/// Parse an append payload: one column map (`{col: value, …}`), or
/// `{rows:[{…}, …]}`, either beside an optional `upsert: true`.
///
/// `rows` is the bulk form only when its value is an array, which no column
/// can hold, so a table with a column called `rows` still appends it. `upsert`
/// is always the flag; a table with a column of that name writes it through
/// `?sql=`, and the append says so rather than reading the flag as data.
pub(crate) fn parse_append(
    shape: &TableShape,
    mut payload: serde_json::Map<String, serde_json::Value>,
) -> Result<AppendRows, String> {
    let upsert = match payload.remove(UPSERT_KEY) {
        None => false,
        Some(_) if shape.column(UPSERT_KEY).is_some() => {
            return Err(format!(
                "`{}` has a column named `{UPSERT_KEY}`, which the append flag of that name would shadow; write that column through ?sql=",
                shape.table
            ));
        }
        Some(serde_json::Value::Bool(flag)) => flag,
        Some(_) => return Err(format!("payload.{UPSERT_KEY} is true or false")),
    };
    let bulk = matches!(payload.get(ROWS_KEY), Some(serde_json::Value::Array(_)));
    let maps: Vec<serde_json::Map<String, serde_json::Value>> = if bulk {
        let Some(serde_json::Value::Array(rows)) = payload.remove(ROWS_KEY) else {
            unreachable!("bulk means payload.rows is an array");
        };
        if let Some(stray) = payload.keys().next() {
            return Err(format!(
                "a bulk append's payload is {{rows:[...], upsert?}}; `{stray}` belongs inside each row"
            ));
        }
        if rows.is_empty() {
            return Err("payload.rows is empty: a bulk append names at least one row".to_string());
        }
        if rows.len() > APPEND_ROWS_MAX {
            return Err(format!(
                "payload.rows holds {} rows; one append inserts at most {APPEND_ROWS_MAX}, so split it into several appends",
                rows.len()
            ));
        }
        rows.into_iter()
            .enumerate()
            .map(|(index, row)| match row {
                serde_json::Value::Object(map) => Ok(map),
                _ => Err(format!(
                    "rows[{index}] is not a column map {{column: value, ...}}"
                )),
            })
            .collect::<Result<_, _>>()?
    } else {
        vec![payload]
    };
    let mut adjustments = Vec::new();
    let rows =
        maps.iter()
            .enumerate()
            .map(|(index, map)| {
                let location = if bulk {
                    format!("payload.rows[{index}]")
                } else {
                    "payload".to_string()
                };
                payload_columns(shape, map, PayloadUse::Insert, &location, &mut adjustments)
                    .map_err(|error| {
                        if bulk {
                            format!("rows[{index}]: {error}")
                        } else {
                            error
                        }
                    })
            })
            .collect::<Result<_, _>>()?;
    Ok(AppendRows {
        rows,
        bulk,
        upsert,
        adjustments,
    })
}

/// One insert (or upsert) statement per row of an append, in row order.
pub(crate) fn append_sql(
    shape: &TableShape,
    append: &AppendRows,
) -> Result<Vec<(String, Vec<Value>)>, String> {
    append
        .rows
        .iter()
        .enumerate()
        .map(|(index, columns)| {
            if append.upsert {
                upsert_sql(shape, columns).map_err(|error| {
                    if append.bulk {
                        format!("rows[{index}]: {error}")
                    } else {
                        error
                    }
                })
            } else {
                Ok(insert_sql(shape, columns))
            }
        })
        .collect()
}

/// The text a primary-key value takes as a URI segment. Null and blob keys
/// have no URI.
pub(crate) fn pk_segment(value: &Value) -> Option<String> {
    match value {
        Value::Integer(value) => Some(value.to_string()),
        Value::Real(value) => Some(value.to_string()),
        Value::Text(value) => Some(value.clone()),
        Value::Null | Value::Blob(_) => None,
    }
}

/// Rows as fetched: the column names and one value vector per row.
struct FetchedRows {
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
}

#[track_caller]
fn fetch<'a, C: cairn_db::storage::QueryConn + ?Sized>(
    conn: &'a C,
    sql: &'a str,
    values: Vec<Value>,
) -> impl std::future::Future<Output = DbResult<FetchedRows>> + Send + 'a {
    let rows = conn.query_rows(sql, values);
    async move {
        let mut rows = rows.await?;
        let columns = rows.column_names();
        let mut fetched = Vec::new();
        while let Some(row) = rows.next().await? {
            let mut values = Vec::with_capacity(row.column_count());
            for index in 0..row.column_count() {
                values.push(row.get_value(index)?);
            }
            fetched.push(values);
        }
        Ok(FetchedRows {
            columns,
            rows: fetched,
        })
    }
}

/// One database store as the row engine sees it.
pub(crate) struct Store<'a> {
    pub db: &'a LocalDb,
    /// The canonical root: `cairn://db` or `cairn://p/P/NAME/db`.
    pub root: String,
    /// Only a thread's own store accepts structured writes.
    pub writable: bool,
}

impl Store<'_> {
    pub(crate) fn table_uri(&self, table: &str) -> String {
        build_db_table_uri(&self.root, table)
    }

    pub(crate) fn row_uri(&self, table: &str, pk: &str) -> String {
        build_db_row_uri(&self.root, table, pk)
    }
}

/// The refusal for a table the store does not hold.
pub(crate) fn no_table(db_root: &str, table: &str) -> String {
    format!("No table `{table}` in {db_root}; read {db_root} for the catalog of tables")
}

/// [`no_table`] when the store's catalog is in hand, so the reply lists it.
pub(crate) fn no_table_among(db_root: &str, table: &str, tables: &[String]) -> String {
    format!(
        "No table `{table}` in {db_root}; its tables are: {}",
        tables.join(", ")
    )
}

/// The row-form refusal for a table without a single-column primary key.
pub(crate) fn rows_have_no_uri(db_root: &str, table: &str) -> String {
    let collection = build_db_table_uri(db_root, table);
    format!(
        "`{table}` has a composite (or no) primary key, so its rows have no URI; read them with {db_root}?sql=, or {collection}?where=COLUMN=VALUE"
    )
}

/// Read a table's row collection (`pk: None`) or one row (`pk: Some`). The
/// affordance is rebuilt from the live schema when the table resolves; when
/// the caller passed none (a content-only read), none is attached.
pub(crate) async fn produce(
    store: &Store<'_>,
    table: &str,
    pk: Option<&str>,
    params: &[QueryParam],
    current: &CairnResource,
    affordance: Option<Affordance>,
    limits: ReadLimits,
) -> RenderedResource {
    let line = |content: String, affordance: Option<Affordance>| RenderedResource {
        content,
        natural_unit: NaturalUnit::Line,
        unit_noun: None,
        total_units: None,
        shown_units: None,
        offset: None,
        limit: None,
        match_count: None,
        grep_shown: None,
        record_prelude_lines: None,
        more_records: false,
        unit_ends: None,
        affordance,
        images: Vec::new(),
        failed: false,
    };
    if table == RESERVED_TABLE_SEGMENT {
        return line(reserved_table_segment_refusal(&store.root), affordance);
    }
    let shape = match load_shape(store.db, table).await {
        Ok(Some(shape)) => shape,
        Ok(None) => return line(no_table(&store.root, table), affordance),
        Err(error) => {
            return line(
                format!("Failed to inspect table `{table}`: {error}"),
                affordance,
            )
        }
    };
    let affordance = affordance.map(|_| {
        let spec = table_affordance(&shape, store, current);
        Affordance {
            kind: SegmentKind::Resource,
            block: render_affordance(&spec),
            spec: Some(spec),
        }
    });
    match pk {
        None => match read_collection(store, &shape, params, limits).await {
            Ok(rendered) => RenderedResource {
                affordance,
                ..rendered
            },
            Err(error) => line(error, affordance),
        },
        Some(pk) => match read_row(store, &shape, pk, params, limits).await {
            Ok(body) => line(body, affordance),
            Err(error) => line(error, affordance),
        },
    }
}

async fn read_collection(
    store: &Store<'_>,
    shape: &TableShape,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<RenderedResource, String> {
    let collection = store.table_uri(&shape.table);
    let query = RowQuery::parse(params, shape, &collection, limits)?;
    let (page_sql, page_values) = query.select_page_sql(shape);
    let (count_sql, count_values) = query.count_sql(shape);
    let (fetched, total) = store
        .db
        .read(move |conn| {
            Box::pin(async move {
                enter_query_only(conn).await;
                let fetched = fetch(conn, &page_sql, page_values).await?;
                let total = run_count(conn, &count_sql, count_values).await?;
                Ok((fetched, total))
            })
        })
        .await
        .map_err(|error| format!("Reading `{}` failed: {error}", shape.table))?;

    let pk_index = shape
        .primary_key()
        .and_then(|pk| fetched.columns.iter().position(|name| *name == pk.name));
    let shown = fetched.rows.len();
    let has_more = query.offset + shown < total;
    let (content, prelude) = match query.format {
        RowFormat::Json => {
            let rows: Vec<serde_json::Value> = fetched
                .rows
                .iter()
                .map(|values| row_object(&fetched.columns, values))
                .collect();
            let document = serde_json::json!({
                "uri": collection,
                "table": shape.table,
                "primaryKey": shape.primary_key().map(|pk| pk.name.clone()),
                "total": total,
                "offset": query.offset,
                "limit": query.limit,
                "hasMore": has_more,
                "rows": rows,
            });
            (document.to_string(), None)
        }
        RowFormat::Markdown => {
            let cell_max = match limits {
                ReadLimits::Paged => Some(CELL_MAX_CHARS),
                ReadLimits::Whole => None,
            };
            let mut truncated = false;
            let mut lines = Vec::with_capacity(shown);
            for values in &fetched.rows {
                let mut cells = Vec::with_capacity(values.len() + 1);
                if let Some(index) = pk_index {
                    cells.push(
                        pk_segment(&values[index])
                            .map(|pk| store.row_uri(&shape.table, &pk))
                            .unwrap_or_default(),
                    );
                }
                for value in values {
                    let (cell, cut) = markdown_cell(value.clone(), limits, cell_max);
                    truncated |= cut;
                    cells.push(cell);
                }
                lines.push(format!("| {} |", cells.join(" | ")));
            }
            let filters = query.describe_filters();
            let mut header = if query.offset == 0 && shown == total {
                format!("{total} rows in {collection}{filters}")
            } else if shown == 0 {
                format!(
                    "0 of {total} rows at offset {} in {collection}{filters}",
                    query.offset
                )
            } else {
                let window = match query.limit {
                    Some(limit) => format!("offset {}, limit {limit}", query.offset),
                    None => format!("offset {}", query.offset),
                };
                format!(
                    "rows {}–{} of {total} in {collection}{filters} ({window})",
                    query.offset + 1,
                    query.offset + shown,
                )
            };
            if truncated {
                header.push_str(&format!(
                    " · cells over {CELL_MAX_CHARS} characters are cut; format=json carries full values"
                ));
            }
            if lines.is_empty() {
                (header, Some(1))
            } else {
                let mut names: Vec<String> = Vec::new();
                if pk_index.is_some() {
                    names.push("uri".to_string());
                }
                names.extend(fetched.columns.iter().map(|name| escape_cell(name)));
                let rule = vec!["---"; names.len()].join(" | ");
                (
                    format!(
                        "{header}\n\n| {} |\n| {rule} |\n{}",
                        names.join(" | "),
                        lines.join("\n")
                    ),
                    Some(4),
                )
            }
        }
    };
    Ok(RenderedResource {
        content,
        natural_unit: NaturalUnit::Record,
        unit_noun: Some("rows"),
        total_units: Some(total),
        shown_units: Some(shown),
        offset: Some(query.offset as i64),
        limit: query.limit,
        match_count: None,
        grep_shown: None,
        record_prelude_lines: prelude,
        more_records: false,
        unit_ends: None,
        affordance: None,
        images: Vec::new(),
        failed: false,
    })
}

async fn read_row(
    store: &Store<'_>,
    shape: &TableShape,
    pk_text: &str,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    let row_uri = store.row_uri(&shape.table, pk_text);
    if let Some(unsupported) = params.iter().find(|param| param.key != "format") {
        return Err(format!(
            "Unsupported query parameter '{}' for {row_uri} (accepted: format)",
            unsupported.key
        ));
    }
    let format = parse_format(params)?;
    let pk = shape
        .primary_key()
        .ok_or_else(|| rows_have_no_uri(&store.root, &shape.table))?;
    let (sql, values) = select_row_sql(shape, pk, pk_text);
    let fetched = store
        .db
        .read(move |conn| {
            Box::pin(async move {
                enter_query_only(conn).await;
                fetch(conn, &sql, values).await
            })
        })
        .await
        .map_err(|error| format!("Reading {row_uri} failed: {error}"))?;
    let values = fetched
        .rows
        .first()
        .ok_or_else(|| format!("No row at {row_uri}"))?;
    Ok(match format {
        RowFormat::Json => serde_json::json!({
            "uri": row_uri,
            "table": shape.table,
            "primaryKey": pk.name,
            "row": row_object(&fetched.columns, values),
        })
        .to_string(),
        RowFormat::Markdown => {
            let lines: Vec<String> = fetched
                .columns
                .iter()
                .zip(values)
                .map(|(name, value)| {
                    format!(
                        "| {} | {} |",
                        escape_cell(name),
                        markdown_cell(value.clone(), limits, None).0
                    )
                })
                .collect();
            format!(
                "Row {row_uri}\n\n| column | value |\n| --- | --- |\n{}",
                lines.join("\n")
            )
        }
    })
}

/// A row as `{column: value}`, values in the SQL JSON projection's encoding
/// (reals and blobs keep their tagged forms). Only columns appear, so a column
/// named `uri` can never collide with the envelope's metadata.
fn row_object(columns: &[String], values: &[Value]) -> serde_json::Value {
    serde_json::Value::Object(
        columns
            .iter()
            .zip(values)
            .map(|(name, value)| (name.clone(), sql_value_to_json(value.clone())))
            .collect(),
    )
}

fn escape_cell(text: &str) -> String {
    text.replace('|', "\\|")
}

/// A value as a markdown table cell: the SQL projection's rendering (newlines
/// and tabs already escaped) with pipes escaped, optionally cut to `max`
/// characters. Returns whether it was cut.
fn markdown_cell(value: Value, limits: ReadLimits, max: Option<usize>) -> (String, bool) {
    let rendered = render_sql_value(value, limits);
    match max {
        Some(max) if rendered.chars().count() > max => {
            let cut: String = rendered.chars().take(max).collect();
            (format!("{}…", escape_cell(&cut)), true)
        }
        _ => (escape_cell(&rendered), false),
    }
}

fn column_key(shape: &TableShape, column: &Column) -> KeyInfo {
    let mut notes = Vec::new();
    if shape.primary_key().is_some_and(|pk| pk.name == column.name) {
        notes.push(if shape.is_rowid_alias(column) {
            "primary key, generated when omitted".to_string()
        } else {
            "primary key".to_string()
        });
    } else if column.pk > 0 {
        notes.push(format!("primary key part {}", column.pk));
    }
    if column.not_null {
        notes.push("not null".to_string());
    }
    if let Some(default) = &column.default {
        notes.push(format!("default {default}"));
    }
    KeyInfo {
        key: column.name.clone(),
        ty: if column.decl_type.is_empty() {
            "any".to_string()
        } else {
            column.decl_type.clone()
        },
        note: notes.join(", "),
        aliases: Vec::new(),
    }
}

/// A placeholder value for a column in a copy-paste example.
fn example_value(column: &Column) -> &'static str {
    match coerce_for_column(&column.decl_type, "0") {
        Value::Integer(_) => "0",
        Value::Real(_) => "0.0",
        _ => "\"...\"",
    }
}

fn example_payload<'c>(columns: impl Iterator<Item = &'c Column>) -> String {
    let fields: Vec<String> = columns
        .map(|column| {
            let key = if column
                .name
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
                && !column.name.starts_with(|ch: char| ch.is_ascii_digit())
            {
                column.name.clone()
            } else {
                serde_json::Value::String(column.name.clone()).to_string()
            };
            format!("{key}:{}", example_value(column))
        })
        .collect();
    format!("{{{}}}", fields.join(","))
}

/// The affordance for a table or row, generated from its live schema: every
/// column with its declared type, nullability, default, and key role, on a
/// read action that filters by any of them; and, for a writable store, the
/// append/patch/delete actions whose payload keys are those columns, so an
/// agent can write a row without reading the schema first.
///
/// It starts from the static contract spec (name, links, filters) and keeps
/// the related resources' actions the contract advertises after its own,
/// replacing only this resource's own actions with live ones.
///
/// The rendered block names its addresses as templates, never the store's or
/// row's own: one table schema then renders one block in every thread, and a
/// read batch's content-hash dedup prints it once. The concrete addresses ride
/// each action's structured `uri`, and the segment header names the target.
pub(crate) fn table_affordance(
    shape: &TableShape,
    store: &Store<'_>,
    current: &CairnResource,
) -> AffordanceSpec {
    let kind = current.kind();
    let collection = store.table_uri(&shape.table);
    let (template_root, example_root) = match kind {
        ResourceKind::ThreadDbTable | ResourceKind::ThreadDbRow => (
            cairn_common::contract::contract_for(ResourceKind::ThreadDb)
                .map_or("cairn://p/{project}/{name}/db", |contract| {
                    contract.uri_template
                }),
            "cairn://p/PROJECT/NAME/db",
        ),
        _ => (store.root.as_str(), store.root.as_str()),
    };
    let collection_template = build_db_table_uri(template_root, &shape.table);
    let collection_example = build_db_table_uri(example_root, &shape.table);
    let row_template = format!("{collection_template}/{{pk}}");
    let mut spec =
        affordance_spec_for_kind(kind, Some(current)).unwrap_or_else(|| AffordanceSpec {
            kind: kind.slug(),
            name: shape.table.clone(),
            links: Vec::new(),
            filters: Vec::new(),
            actions: Vec::new(),
        });
    // `affordance_spec_for_kind` lists the contract's own mutations first, then
    // its related resources'. Keep the related ones (the SQL write on the
    // database root) and rebuild the own ones from the live shape.
    let own =
        cairn_common::contract::contract_for(kind).map_or(0, |contract| contract.mutations.len());
    let related = spec.actions.split_off(own.min(spec.actions.len()));
    let pk = shape.primary_key();
    let columns: Vec<KeyInfo> = shape
        .columns
        .iter()
        .map(|column| column_key(shape, column))
        .collect();
    let first_filter = shape
        .columns
        .iter()
        .find(|column| pk.is_none_or(|pk| pk.name != column.name))
        .or(shape.columns.first())
        .map(|column| column.name.clone())
        .unwrap_or_default();

    let mut actions = vec![ActionSpec {
        label: format!("read rows (columns below; filter with where= {WHERE_FORMS})"),
        mode: "read".to_string(),
        uri_template: collection_template.clone(),
        uri: Some(collection.clone()),
        required: Vec::new(),
        optional: columns.clone(),
        example: format!(
            "read({{paths:[\"{collection_example}?where={first_filter}=...&format=json\"]}})"
        ),
        guidance: Some(match (pk, store.writable) {
            (Some(_), true) => "; each row's URI is the collection plus its primary key".to_string(),
            (Some(_), false) => "; each row's URI is the collection plus its primary key; this store is read-only, so every write mode is refused".to_string(),
            (None, true) => "; this table has a composite (or no) primary key, so its rows have no URI".to_string(),
            (None, false) => "; this table has a composite (or no) primary key, so its rows have no URI; this store is read-only, so every write mode is refused".to_string(),
        }),
    }];

    if store.writable {
        let (required, optional): (Vec<&Column>, Vec<&Column>) = shape
            .columns
            .iter()
            .partition(|column| shape.required_for_insert(column));
        let example_columns: Vec<&Column> = if required.is_empty() {
            optional
                .iter()
                .copied()
                .filter(|column| !shape.is_rowid_alias(column))
                .take(1)
                .collect()
        } else {
            required.clone()
        };
        let upsert_guidance = if key_columns(shape).is_empty() {
            format!("; this table has no primary key, so {UPSERT_KEY}:true is refused")
        } else {
            format!(
                "; add {UPSERT_KEY}:true to update the given columns of a row whose primary key exists, leaving its other columns as stored (the row still names every required column, which SQLite checks before the key conflict)"
            )
        };
        actions.push(ActionSpec {
            label: format!(
                "insert one row, or {{{ROWS_KEY}:[...]}} for up to {APPEND_ROWS_MAX} in one transaction; the reply carries each row's URI"
            ),
            mode: ChangeMode::Append.as_str().to_string(),
            uri_template: collection_template.clone(),
            uri: Some(collection.clone()),
            required: required
                .iter()
                .map(|column| column_key(shape, column))
                .collect(),
            optional: optional
                .iter()
                .map(|column| column_key(shape, column))
                .collect(),
            example: format!(
                "write({{changes:[{{target:\"{collection_example}\",mode:\"append\",payload:{}}}]}})",
                example_payload(example_columns.into_iter())
            ),
            guidance: Some(upsert_guidance),
        });
        if let Some(pk) = pk {
            let patchable: Vec<&Column> = shape
                .columns
                .iter()
                .filter(|column| column.name != pk.name)
                .collect();
            let row_uri = match current {
                CairnResource::ThreadDbRow { pk, .. } => Some(store.row_uri(&shape.table, pk)),
                _ => None,
            };
            let target = format!("{collection_example}/PK");
            actions.push(ActionSpec {
                label: "update columns of one row".to_string(),
                mode: ChangeMode::Patch.as_str().to_string(),
                uri_template: row_template.clone(),
                uri: row_uri.clone(),
                required: Vec::new(),
                optional: patchable
                    .iter()
                    .map(|column| column_key(shape, column))
                    .collect(),
                example: format!(
                    "write({{changes:[{{target:\"{target}\",mode:\"patch\",payload:{}}}]}})",
                    example_payload(patchable.iter().copied().take(1))
                ),
                guidance: Some(
                    "; the primary key is the row's address and is not patchable".to_string(),
                ),
            });
            if shape.column("old_string").is_none() {
                let texts = text_columns(shape);
                let field_note = match texts.as_slice() {
                    [only] => format!(
                        "the text column to edit; defaults to `{}`, the only one",
                        only.name
                    ),
                    _ => format!(
                        "the text column to edit, one of: {}; without it, the one whose text contains old_string",
                        text_column_list(shape)
                    ),
                };
                let example_field = texts
                    .first()
                    .map(|column| serde_json::Value::String(column.name.clone()).to_string())
                    .unwrap_or_else(|| "\"COLUMN\"".to_string());
                let operation_key = |key: &str, ty: &str, note: String| KeyInfo {
                    key: key.to_string(),
                    ty: ty.to_string(),
                    note,
                    aliases: Vec::new(),
                };
                actions.push(ActionSpec {
                    label: "replace text in place in one column of one row".to_string(),
                    mode: ChangeMode::Patch.as_str().to_string(),
                    uri_template: row_template.clone(),
                    uri: row_uri.clone(),
                    required: vec![
                        operation_key("old_string", "str", "must match exactly once unless replace_all".to_string()),
                        operation_key("new_string", "str", String::new()),
                    ],
                    optional: vec![
                        operation_key("field", "str", field_note),
                        operation_key("replace_all", "bool", "replace every match".to_string()),
                    ],
                    example: format!(
                        "write({{changes:[{{target:\"{target}\",mode:\"patch\",payload:{{old_string:\"old\",new_string:\"new\",field:{example_field}}}}}]}})"
                    ),
                    guidance: Some(
                        "; other columns may ride beside it as whole values, but not the edited one"
                            .to_string(),
                    ),
                });
            }
            actions.push(ActionSpec {
                label: "delete one row".to_string(),
                mode: ChangeMode::Delete.as_str().to_string(),
                uri_template: row_template,
                uri: row_uri,
                required: Vec::new(),
                optional: Vec::new(),
                example: format!("write({{changes:[{{target:\"{target}\",mode:\"delete\"}}]}})"),
                guidance: None,
            });
        }
        let scoped = format!("{collection_example}?where={first_filter}=...");
        let filterable: Vec<&Column> = shape
            .columns
            .iter()
            .filter(|column| pk.is_none_or(|pk| pk.name != column.name))
            .collect();
        let where_guidance = format!(
            "; where= in the target is required ({WHERE_FORMS}); a collection write without it is refused"
        );
        actions.push(ActionSpec {
            label: "update columns of every row where= matches; the reply carries the count"
                .to_string(),
            mode: ChangeMode::Patch.as_str().to_string(),
            uri_template: format!("{collection_template}?where=COLUMN=VALUE"),
            uri: None,
            required: Vec::new(),
            optional: filterable
                .iter()
                .map(|column| column_key(shape, column))
                .collect(),
            example: format!(
                "write({{changes:[{{target:\"{scoped}\",mode:\"patch\",payload:{}}}]}})",
                example_payload(filterable.iter().copied().take(1))
            ),
            guidance: Some(where_guidance.clone()),
        });
        actions.push(ActionSpec {
            label: "delete every row where= matches; the reply carries the count".to_string(),
            mode: ChangeMode::Delete.as_str().to_string(),
            uri_template: format!("{collection_template}?where=COLUMN=VALUE"),
            uri: None,
            required: Vec::new(),
            optional: Vec::new(),
            example: format!("write({{changes:[{{target:\"{scoped}\",mode:\"delete\"}}]}})"),
            guidance: Some(where_guidance),
        });
    }
    actions.extend(related);
    spec.actions = actions;
    spec
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fetch_preserves_caller_attribution_and_consumes_tracked_rows() {
        use cairn_db::storage::{QueryConn, QueryRows, TrackedConnection};
        use std::future::Future;
        use std::panic::Location;
        use std::sync::OnceLock;

        struct Probe<'c> {
            conn: &'c TrackedConnection,
            site: OnceLock<&'static Location<'static>>,
        }

        impl QueryConn for Probe<'_> {
            #[track_caller]
            fn query_rows<'a, P>(
                &'a self,
                sql: &'a str,
                params: P,
            ) -> impl Future<Output = DbResult<QueryRows>> + Send + 'a
            where
                P: cairn_db::turso::IntoParams + Send + 'a,
            {
                self.site.set(Location::caller()).unwrap();
                self.conn.query_rows(sql, params)
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open(dir.path().join("fetch.db")).await.unwrap();
        db.read(|conn| {
            Box::pin(async move {
                let probe = Probe {
                    conn,
                    site: OnceLock::new(),
                };
                const SQL: &str = "SELECT ?1 AS n UNION ALL SELECT NULL";
                let line = line!() + 1;
                let pending = fetch(&probe, SQL, vec![Value::Integer(7)]);
                let site = probe.site.get().unwrap();
                assert_eq!((site.file(), site.line()), (file!(), line));

                pending.await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    fn column(
        name: &str,
        decl_type: &str,
        not_null: bool,
        default: Option<&str>,
        pk: i64,
    ) -> Column {
        Column {
            name: name.to_string(),
            decl_type: decl_type.to_string(),
            not_null,
            default: default.map(str::to_string),
            pk,
            json: None,
        }
    }

    fn attempts() -> TableShape {
        TableShape {
            table: "attempts".to_string(),
            columns: vec![
                column("id", "INTEGER", false, None, 1),
                column("problem", "TEXT", true, None, 0),
                column("lang", "TEXT", true, Some("'rust'"), 0),
                column("created_at", "INTEGER", false, None, 0),
            ],
        }
    }

    fn params(query: &str) -> Vec<QueryParam> {
        cairn_common::query::parse_query_params(query).unwrap()
    }

    const URI: &str = "cairn://p/cairn/t/db/attempts";

    #[test]
    fn a_where_value_may_itself_contain_equals() {
        let query = RowQuery::parse(
            &params("where=problem=a=b"),
            &attempts(),
            URI,
            ReadLimits::Paged,
        )
        .unwrap();
        assert_eq!(
            query.filters[0],
            Filter::Eq("problem".to_string(), vec![Value::Text("a=b".to_string())])
        );
        // A `!=` inside the value is data, not negation.
        let query = RowQuery::parse(
            &params("where=problem=a!=b"),
            &attempts(),
            URI,
            ReadLimits::Paged,
        )
        .unwrap();
        assert_eq!(
            query.filters[0],
            Filter::Eq("problem".to_string(), vec![Value::Text("a!=b".to_string())])
        );
    }

    #[test]
    fn a_negated_untyped_value_excludes_both_of_its_readings() {
        let shape = TableShape {
            table: "kv".to_string(),
            columns: vec![
                column("k", "", false, None, 1),
                column("score", "", false, None, 0),
            ],
        };
        let query =
            RowQuery::parse(&params("where=score!=5"), &shape, URI, ReadLimits::Paged).unwrap();
        let (sql, values) = query.count_sql(&shape);
        assert!(
            sql.ends_with("WHERE (\"score\" IS NULL OR NOT (\"score\" IN (?, ?)))"),
            "{sql}"
        );
        assert_eq!(values, vec![Value::Integer(5), Value::Text("5".into())]);
    }

    #[test]
    fn filtered_writes_take_only_where_and_need_one() {
        let shape = attempts();
        parse_write_filters(&params("where=lang=x&limit=1"), &shape, URI, "patch").unwrap_err();
    }

    #[test]
    #[allow(clippy::useless_vec)]
    fn upsert_updates_only_the_given_columns_on_a_key_conflict() {
        let shape = attempts();
        let columns = vec![
            ("id".to_string(), Value::Integer(7)),
            ("problem".to_string(), Value::Text("two-sum".into())),
        ];
        upsert_sql(&shape, &columns[1..]).unwrap_err();
        // Naming only the key still returns the row on a conflict.
        let nullable = TableShape {
            table: "seen".to_string(),
            columns: vec![
                column("id", "INTEGER", false, None, 1),
                column("at", "INTEGER", false, None, 0),
            ],
        };
        assert!(upsert_sql(&nullable, &columns[..1])
            .unwrap()
            .0
            .contains("DO UPDATE SET \"id\" = excluded.\"id\" RETURNING"));
    }

    #[test]
    fn an_append_is_one_row_or_a_capped_array_of_rows_and_names_the_bad_one() {
        let shape = attempts();
        let object = |value: serde_json::Value| value.as_object().unwrap().clone();
        parse_append(&shape, object(serde_json::json!({"rows": [{}, 3]}))).unwrap_err();
        parse_append(
            &shape,
            object(serde_json::json!({"rows": [{"problem": "a"}], "problem": "b"})),
        )
        .unwrap_err();
        parse_append(&shape, object(serde_json::json!({"rows": []}))).unwrap_err();
        let many = vec![serde_json::json!({"problem": "a"}); APPEND_ROWS_MAX + 1];
        parse_append(&shape, object(serde_json::json!({ "rows": many }))).unwrap_err();
        parse_append(
            &shape,
            object(serde_json::json!({"problem": "a", "upsert": 1})),
        )
        .unwrap_err();

        // A column called `upsert` is shadowed by the flag, and says so.
        let flagged = TableShape {
            table: "flags".to_string(),
            columns: vec![
                column("id", "INTEGER", false, None, 1),
                column("upsert", "INTEGER", false, None, 0),
            ],
        };
        parse_append(&flagged, object(serde_json::json!({"upsert": true}))).unwrap_err();
    }

    #[test]
    fn unknown_columns_and_keys_are_refused_by_name() {
        RowQuery::parse(&params("where=nope=1"), &attempts(), URI, ReadLimits::Paged).unwrap_err();
        RowQuery::parse(&params("order=-nope"), &attempts(), URI, ReadLimits::Paged).unwrap_err();
        RowQuery::parse(&params("sql=SELECT 1"), &attempts(), URI, ReadLimits::Paged).unwrap_err();
        RowQuery::parse(
            &params("where=problem"),
            &attempts(),
            URI,
            ReadLimits::Paged,
        )
        .unwrap_err();
        RowQuery::parse(&params("format=csv"), &attempts(), URI, ReadLimits::Paged).unwrap_err();
    }

    #[test]
    fn descending_order_keeps_the_primary_key_as_tie_breaker() {
        let query = RowQuery::parse(
            &params("order=-created_at"),
            &attempts(),
            URI,
            ReadLimits::Paged,
        )
        .unwrap();
        assert!(query
            .select_page_sql(&attempts())
            .0
            .contains("ORDER BY \"created_at\" DESC, \"id\" ASC"));
    }

    /// A model's page is defaulted and capped; code gets every row unless it
    /// asks for fewer, and exactly what it asks for when it does.
    #[test]
    fn limit_is_capped_and_defaults_only_for_a_model() {
        let parse = |query: &str, limits| RowQuery::parse(&params(query), &attempts(), URI, limits);
        let query = parse("limit=5000", ReadLimits::Paged).unwrap();
        assert_eq!(query.limit, Some(DB_SQL_MAX_LIMIT));
        assert_eq!(
            parse("", ReadLimits::Paged).unwrap().limit,
            Some(DB_SQL_DEFAULT_LIMIT)
        );
        let whole = parse("offset=2", ReadLimits::Whole).unwrap();
        assert_eq!(whole.limit, None);
        assert!(whole
            .select_page_sql(&attempts())
            .1
            .ends_with(&[Value::Integer(-1), Value::Integer(2)]));
        assert_eq!(
            parse("limit=5000", ReadLimits::Whole).unwrap().limit,
            Some(5000)
        );
    }

    #[test]
    fn affinity_coercion_follows_sqlite_rules() {
        assert_eq!(coerce_for_column("INTEGER", "7"), Value::Integer(7));
        assert_eq!(coerce_for_column("bigint", "-3"), Value::Integer(-3));
        assert_eq!(
            coerce_for_column("INTEGER", "seven"),
            Value::Text("seven".into())
        );
        assert_eq!(coerce_for_column("TEXT", "7"), Value::Text("7".into()));
        assert_eq!(
            coerce_for_column("VARCHAR(10)", "7"),
            Value::Text("7".into())
        );
        assert_eq!(coerce_for_column("", "7"), Value::Text("7".into()));
        assert_eq!(coerce_for_column("BLOB", "7"), Value::Text("7".into()));
        assert_eq!(coerce_for_column("REAL", "7"), Value::Real(7.0));
        assert_eq!(coerce_for_column("DOUBLE", "1.5"), Value::Real(1.5));
        assert_eq!(coerce_for_column("NUMERIC", "7"), Value::Integer(7));
        assert_eq!(coerce_for_column("DECIMAL", "1.5"), Value::Real(1.5));
        assert_eq!(coerce_for_column("BOOLEAN", "x"), Value::Text("x".into()));
    }

    #[test]
    fn identifiers_are_quoted_including_embedded_quotes() {
        let shape = TableShape {
            table: "we\"ird".to_string(),
            columns: vec![column("k\"ey", "TEXT", false, None, 1)],
        };
        let query =
            RowQuery::parse(&params("where=k\"ey=x"), &shape, URI, ReadLimits::Paged).unwrap();
        assert_eq!(
            query.count_sql(&shape).0,
            "SELECT COUNT(*) FROM \"we\"\"ird\" WHERE \"k\"\"ey\" = ?"
        );
    }

    #[test]
    fn payloads_close_against_the_live_columns() {
        let shape = attempts();
        let payload = |value: serde_json::Value| value.as_object().unwrap().clone();
        let mut adjusted = Vec::new();
        let error = payload_columns(
            &shape,
            &payload(serde_json::json!({"nope": 1})),
            PayloadUse::Insert,
            "payload",
            &mut adjusted,
        )
        .unwrap_err();
        assert!(
            error.contains("no column `nope`") && error.contains("id, problem, lang, created_at"),
            "{error}"
        );
        payload_columns(
            &shape,
            &payload(serde_json::json!({"ID": 2})),
            PayloadUse::Update,
            "payload",
            &mut adjusted,
        )
        .unwrap_err();
        // An array binds as its JSON text, which is what a JSON column stores.
        assert_eq!(
            payload_columns(
                &shape,
                &payload(serde_json::json!({"problem": [1]})),
                PayloadUse::Insert,
                "payload",
                &mut adjusted,
            )
            .unwrap()
            .len(),
            1
        );
        assert_eq!(
            payload_columns(
                &shape,
                &payload(serde_json::json!({"PROBLEM": "x", "id": true})),
                PayloadUse::Insert,
                "payload",
                &mut adjusted,
            )
            .unwrap()
            .len(),
            2
        );
        assert!(adjusted.is_empty(), "{adjusted:?}");
    }

    fn journal() -> TableShape {
        TableShape {
            table: "journal".to_string(),
            columns: vec![
                column("id", "INTEGER", false, None, 1),
                column("kind", "TEXT", true, None, 0),
                column("note", "TEXT", true, None, 0),
                column("refs", "TEXT", true, Some("'[]'"), 0),
            ],
        }
    }

    #[test]
    fn a_key_with_one_meaning_is_written_to_that_column_and_reported() {
        let payload = |value: serde_json::Value| value.as_object().unwrap().clone();
        let mut adjusted = Vec::new();
        let columns = payload_columns(
            &journal(),
            &payload(serde_json::json!({"kind": "decision", "body": "Kept it"})),
            PayloadUse::Insert,
            "payload",
            &mut adjusted,
        )
        .unwrap();
        assert!(columns.contains(&("note".to_string(), Value::Text("Kept it".into()))));

        // A typo within two edits maps the same way, on any table.
        let mut adjusted = Vec::new();
        let columns = payload_columns(
            &attempts(),
            &payload(serde_json::json!({"problme": "x"})),
            PayloadUse::Insert,
            "payload.rows[2]",
            &mut adjusted,
        )
        .unwrap();
        assert_eq!(columns[0].0, "problem");
        assert_eq!(adjusted[0].location, "payload.rows[2]");

        // Two keys landing on one column is not one definite row.
        payload_columns(
            &journal(),
            &payload(serde_json::json!({"note": "a", "text": "b"})),
            PayloadUse::Insert,
            "payload",
            &mut Vec::new(),
        )
        .unwrap_err();
        // An alias applies only to the table it belongs to.
        assert!(attempts().mapped_column("body").is_none());
    }

    #[test]
    fn a_headline_too_long_is_shortened_at_a_word_and_reported() {
        let headlines = TableShape {
            table: "headlines".to_string(),
            columns: vec![
                column("id", "INTEGER", false, None, 1),
                column("line", "TEXT", true, None, 0),
                column("ref", "TEXT", true, None, 0),
            ],
        };
        let long = "word ".repeat(60);
        let mut adjusted = Vec::new();
        let columns = payload_columns(
            &headlines,
            &serde_json::json!({"headline": long, "ref": "cairn://p/cairn/1"})
                .as_object()
                .unwrap()
                .clone(),
            PayloadUse::Insert,
            "payload",
            &mut adjusted,
        )
        .unwrap();
        let Value::Text(line) = &columns[0].1 else {
            panic!("{columns:?}")
        };
        assert!(line.chars().count() <= HEADLINE_LINE_MAX, "{line}");
        assert!(line.ends_with("word\u{2026}"), "{line}");
        assert_eq!(adjusted.len(), 2, "{adjusted:?}");
        assert_eq!(shorten_at_word(&"x".repeat(300), 250).chars().count(), 250);

        // Newline padding counts toward SQLite's length(trim(line)), whose
        // trim strips spaces only; the stored line carries none of it.
        let padded = format!("{}Padded headline", "\n".repeat(300));
        let mut adjusted = Vec::new();
        let columns = payload_columns(
            &headlines,
            &serde_json::json!({"line": padded, "ref": "cairn://p/cairn/1"})
                .as_object()
                .unwrap()
                .clone(),
            PayloadUse::Insert,
            "payload",
            &mut adjusted,
        )
        .unwrap();
        assert_eq!(columns[0].1, Value::Text("Padded headline".into()));
    }

    async fn seeded_store() -> (tempfile::TempDir, LocalDb) {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open(&dir.path().join("t.db")).await.unwrap();
        db.execute_batch(
            "CREATE TABLE attempts(id INTEGER PRIMARY KEY, problem TEXT NOT NULL, created_at INTEGER);
             INSERT INTO attempts VALUES (1, 'two-sum', 10), (2, 'two-sum', 30), (3, 'three|sum', 20);
             CREATE TABLE pairs(a TEXT, b TEXT, PRIMARY KEY(a, b));
             INSERT INTO pairs VALUES ('x', 'y');
             CREATE TABLE keyed(slug TEXT PRIMARY KEY, body TEXT);
             INSERT INTO keyed VALUES ('a b/c', 'spaced');",
        )
        .await
        .unwrap();
        (dir, db)
    }

    fn table_resource(table: &str) -> CairnResource {
        CairnResource::ThreadDbTable {
            project: "cairn".to_string(),
            name: "t".to_string(),
            table: table.to_string(),
        }
    }

    #[tokio::test]
    async fn collection_reads_filter_order_and_render_row_uris() {
        let (_dir, db) = seeded_store().await;
        let store = Store {
            db: &db,
            root: "cairn://p/cairn/t/db".to_string(),
            writable: true,
        };
        let rendered = produce(
            &store,
            "attempts",
            None,
            &params("where=problem=two-sum&order=-created_at&format=json"),
            &table_resource("attempts"),
            None,
            ReadLimits::Paged,
        )
        .await;
        assert_eq!(rendered.total_units, Some(2));

        // Past the model's 100-row default page: code with no limit gets every
        // row, and an explicit limit is exact for either reader.
        let values = (1..=150)
            .map(|id| format!("({id})"))
            .collect::<Vec<_>>()
            .join(", ");
        db.execute_batch(&format!(
            "CREATE TABLE many(id INTEGER PRIMARY KEY); INSERT INTO many VALUES {values};"
        ))
        .await
        .unwrap();
        for (query, limits, shown) in [
            ("", ReadLimits::Whole, 150),
            ("", ReadLimits::Paged, 100),
            ("limit=5", ReadLimits::Whole, 5),
            ("limit=5", ReadLimits::Paged, 5),
        ] {
            let many = produce(
                &store,
                "many",
                None,
                &params(query),
                &table_resource("many"),
                None,
                limits,
            )
            .await;
            assert_eq!(many.total_units, Some(150), "{query} {limits:?}");
            assert_eq!(many.shown_units, Some(shown), "{query} {limits:?}");
        }

        let keyed = produce(
            &store,
            "keyed",
            None,
            &[],
            &table_resource("keyed"),
            None,
            ReadLimits::Paged,
        )
        .await;
        assert!(
            keyed
                .content
                .contains("cairn://p/cairn/t/db/keyed/a%20b%2Fc"),
            "{}",
            keyed.content
        );
    }

    #[tokio::test]
    async fn row_reads_coerce_the_key_and_refuse_keyless_tables() {
        let (_dir, db) = seeded_store().await;
        let store = Store {
            db: &db,
            root: "cairn://db".to_string(),
            writable: false,
        };
        let spaced = produce(
            &store,
            "keyed",
            Some("a b/c"),
            &[],
            &CairnResource::DbRow {
                table: "keyed".into(),
                pk: "a b/c".into(),
            },
            None,
            ReadLimits::Paged,
        )
        .await;
        assert!(
            spaced.content.contains("| body | spaced |"),
            "{}",
            spaced.content
        );
    }
}
