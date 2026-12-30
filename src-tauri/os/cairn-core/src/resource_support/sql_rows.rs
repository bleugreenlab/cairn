use cairn_common::adjustment::{nearest, unique_nearest};
use cairn_common::query::QueryParam;
use cairn_db::turso::Value;
use cairn_uri::{reserved_table_segment_refusal, RESERVED_TABLE_SEGMENT};

use super::sql_values::{enter_query_only, render_sql_value};
use crate::resource_support::paging::ReadLimits;
use crate::threads::namespace::{SqlScope, SqlSource};
use cairn_core_base::storage::DbResult;
use cairn_core_base::threads::db_schema::quote_identifier;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub decl_type: String,
    pub not_null: bool,
    pub default: Option<String>,
    pub pk: i64,
    pub json: Option<JsonShape>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonShape {
    Array,
    Object,
    Any,
}

impl JsonShape {
    pub fn described(self) -> &'static str {
        match self {
            Self::Array => "a JSON array",
            Self::Object => "a JSON object",
            Self::Any => "JSON text",
        }
    }

    pub fn example(self) -> &'static str {
        match self {
            Self::Array => "[\"…\", \"…\"]",
            Self::Object => "{\"key\": \"…\"}",
            Self::Any => "[\"…\"] or {\"key\": \"…\"}",
        }
    }

    pub fn admits(self, value: &serde_json::Value) -> bool {
        match self {
            Self::Array => value.is_array(),
            Self::Object => value.is_object(),
            Self::Any => true,
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum SchemaToken {
    Word(String),
    Text(String),
    Punct(char),
}

pub fn schema_tokens(sql: &str) -> Vec<SchemaToken> {
    let mut chars = sql.chars().peekable();
    let mut out = Vec::new();
    while let Some(ch) = chars.next() {
        match ch {
            '\'' | '"' | '`' | '[' => {
                let close = if ch == '[' { ']' } else { ch };
                let mut text = String::new();
                while let Some(next) = chars.next() {
                    if next == close {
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

pub fn json_columns(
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
            // WHY: A trigger can read a namesake column belonging to a different table.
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableShape {
    pub table: String,
    pub columns: Vec<Column>,
}

impl TableShape {
    pub async fn load(
        conn: &cairn_db::storage::TrackedConnection,
        scope: &SqlScope,
        table: &str,
    ) -> DbResult<Option<Self>> {
        let mut names = scope.query(
            conn,
            "SELECT name FROM sqlite_schema WHERE type IN ('table', 'view') AND name = ?1 COLLATE NOCASE",
            [table],
        ).await?;
        let declared = names
            .next()
            .await?
            .map(|row| row.get::<String>(0))
            .transpose()?;
        drop(names);
        let table = declared.as_deref().unwrap_or(table);
        let mut rows = scope
            .query(
                conn,
                format!("PRAGMA table_info({})", quote_identifier(table)),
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
            let mut rows = scope
                .query(
                    conn,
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

    pub fn primary_key(&self) -> Option<&Column> {
        let mut keys = self.columns.iter().filter(|column| column.pk > 0);
        let first = keys.next()?;
        keys.next().is_none().then_some(first)
    }

    pub fn column(&self, name: &str) -> Option<&Column> {
        self.columns
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(name))
    }

    pub fn mapped_column(&self, name: &str) -> Option<&Column> {
        self.aliased_column(name).or_else(|| {
            let names: Vec<&str> = self.columns.iter().map(|c| c.name.as_str()).collect();
            unique_nearest(name, &names).and_then(|meant| self.column(meant))
        })
    }

    pub fn aliased_column(&self, name: &str) -> Option<&Column> {
        let folded = cairn_common::adjustment::fold(name);
        STARTER_COLUMN_ALIASES
            .iter()
            .find(|(table, aliases, _)| {
                self.table.eq_ignore_ascii_case(table) && aliases.contains(&folded.as_str())
            })
            .and_then(|(_, _, column)| self.column(column))
    }

    pub fn column_names(&self) -> String {
        self.columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    }

    pub fn is_rowid_alias(&self, column: &Column) -> bool {
        self.primary_key().is_some_and(|pk| {
            pk.name == column.name && pk.decl_type.eq_ignore_ascii_case("INTEGER")
        })
    }

    pub fn required_for_insert(&self, column: &Column) -> bool {
        if self.is_rowid_alias(column) {
            return false;
        }
        let addressing_key = self.primary_key().is_some_and(|pk| pk.name == column.name);
        (column.not_null || addressing_key) && column.default.is_none()
    }
}

pub async fn load_shape(db: &dyn SqlSource, table: &str) -> DbResult<Option<TableShape>> {
    let table = table.to_string();
    let scope = db.scope();
    db.local()
        .read(move |conn| {
            Box::pin(async move {
                enter_query_only(conn).await;
                TableShape::load(conn, &scope, &table).await
            })
        })
        .await
}

pub fn coerce_for_column(decl_type: &str, text: &str) -> Value {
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

pub fn has_no_affinity(decl_type: &str) -> bool {
    let declared = decl_type.to_ascii_uppercase();
    let earlier = ["INT", "CHAR", "CLOB", "TEXT"]
        .iter()
        .any(|marker| declared.contains(marker));
    declared.is_empty() || (declared.contains("BLOB") && !earlier)
}

pub fn match_values(decl_type: &str, text: &str) -> Vec<Value> {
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

pub fn equality_sql(column: &str, candidates: &[Value]) -> String {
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

pub const NULL_WORD: &str = "null";

pub const WHERE_FORMS: &str =
    "COL=VALUE, COL!=VALUE, COL=null or COL!=null (repeatable, ANDed; LIKE and ranges stay in ?sql=)";

pub const STARTER_COLUMN_ALIASES: &[(&str, &[&str], &str)] = &[
    (
        "journal",
        &["body", "text", "content", "summary", "entry"],
        "note",
    ),
    ("headlines", &["text", "headline"], "line"),
];

pub const COLUMN_MAPPED: &str =
    "the table has no column of that name, and this is the one column it can mean";

pub const COLUMN_REASSIGNED: &str =
    "two keys resolved to one column; the closer match kept it, and this key fills the one required column no key named";

pub fn no_column(shape: &TableShape, name: &str) -> String {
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

pub fn malformed_json_hint(shape: &TableShape) -> Option<String> {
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

#[derive(Debug, Clone, PartialEq)]
pub enum Filter {
    Eq(String, Vec<Value>),
    Ne(String, Vec<Value>),
    IsNull(String),
    NotNull(String),
}

impl Filter {
    pub fn parse(text: &str, shape: &TableShape) -> Result<Self, String> {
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

    pub fn sql(&self) -> String {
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

    pub fn values(&self) -> &[Value] {
        match self {
            Self::Eq(_, candidates) | Self::Ne(_, candidates) => candidates,
            Self::IsNull(_) | Self::NotNull(_) => &[],
        }
    }

    pub fn describe(&self) -> String {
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

pub fn parse_filters(params: &[QueryParam], shape: &TableShape) -> Result<Vec<Filter>, String> {
    params
        .iter()
        .filter(|param| param.key == "where")
        .map(|param| Filter::parse(&param.value, shape))
        .collect()
}

pub fn where_sql(filters: &[Filter]) -> (String, Vec<Value>) {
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

pub fn count_sql(shape: &TableShape, filters: &[Filter]) -> (String, Vec<Value>) {
    let (where_sql, values) = where_sql(filters);
    (
        format!(
            "SELECT COUNT(*) FROM {}{where_sql}",
            quote_identifier(&shape.table)
        ),
        values,
    )
}

pub async fn run_count(
    conn: &cairn_db::storage::TrackedConnection,
    scope: &SqlScope,
    sql: &str,
    values: Vec<Value>,
) -> DbResult<usize> {
    let mut count = scope.query(conn, sql, values).await?;
    Ok(match count.next().await? {
        Some(row) => row.get::<i64>(0)?.max(0) as usize,
        None => 0,
    })
}

pub async fn count_matching_rows(
    db: &dyn SqlSource,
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
    let scope = db.scope();
    db.local()
        .read(move |conn| {
            Box::pin(async move {
                enter_query_only(conn).await;
                run_count(conn, &scope, &sql, values).await
            })
        })
        .await
        .map(Some)
        .map_err(|error| format!("Counting `{table}` failed: {error}"))
}

pub fn describe_filters(filters: &[Filter]) -> String {
    if filters.is_empty() {
        return String::new();
    }
    let terms: Vec<String> = filters.iter().map(Filter::describe).collect();
    format!(" where {}", terms.join(" and "))
}

pub fn sql_param(value: &serde_json::Value) -> Result<Value, String> {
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
pub mod sql_param_tests {
    use super::*;

    #[test]
    pub fn arrays_and_objects_bind_as_their_json_text() {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadUse {
    Insert,
    Update,
}

pub fn pk_segment(value: &Value) -> Option<String> {
    match value {
        Value::Integer(value) => Some(value.to_string()),
        Value::Real(value) => Some(value.to_string()),
        Value::Text(value) => Some(value.clone()),
        Value::Null | Value::Blob(_) => None,
    }
}

pub fn no_table(db_root: &str, table: &str) -> String {
    format!("No table `{table}` in {db_root}; read {db_root} for the catalog of tables")
}

pub fn no_table_among(db_root: &str, table: &str, tables: &[String]) -> String {
    format!(
        "No table `{table}` in {db_root}; its tables are: {}",
        tables.join(", ")
    )
}
