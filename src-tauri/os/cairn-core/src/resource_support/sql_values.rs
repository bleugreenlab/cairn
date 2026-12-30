use base64::Engine;
use cairn_db::turso::Value;

use crate::resource_support::paging::ReadLimits;
use crate::threads::namespace::SqlSource;

pub const DB_SQL_DEFAULT_LIMIT: usize = 100;

pub const DB_SQL_MAX_LIMIT: usize = 1_000;

// WHY: query_only is best-effort on Turso; callers must still enforce read-only SQL.
pub async fn enter_query_only(conn: &cairn_core_base::storage::TrackedConnection) {
    conn.exempt_from_plan_audit();
    let _ = conn.execute("PRAGMA query_only = ON", ()).await;
}

pub async fn query_plan(
    conn: &cairn_core_base::storage::TrackedConnection,
    scope: &crate::threads::namespace::SqlScope,
    sql: &str,
) -> cairn_core_base::storage::DbResult<Vec<String>> {
    let mut rows = scope
        .query(conn, format!("EXPLAIN QUERY PLAN {sql}"), ())
        .await?;
    let mut details = Vec::new();
    while let Some(row) = rows.next().await? {
        details.push(row.get::<String>(row.column_count() - 1)?);
    }
    Ok(details)
}

pub async fn guard_scan(
    conn: &cairn_core_base::storage::TrackedConnection,
    scope: &crate::threads::namespace::SqlScope,
    sql: &str,
    opt_in: &str,
) -> cairn_core_base::storage::DbResult<Option<Vec<String>>> {
    use cairn_core_base::storage::DbError;
    use cairn_db::storage::census::quote_identifier;
    use cairn_db::storage::plan_audit::{classify, explain, SchemaView};

    const LARGE_ROWID: i64 = 100_000;
    if !matches!(
        super::sql_policy::sql_tokens(sql)
            .first()
            .map(String::as_str),
        Some("SELECT" | "WITH")
    ) {
        return Ok(None);
    }
    let plan = query_plan(conn, scope, sql).await?;
    if !plan.iter().any(|detail| {
        unindexed_scan(detail).is_some() || detail.trim_start().starts_with("HASH JOIN ")
    }) {
        return Ok(Some(plan));
    }

    // WHY: EQP can name an alias or a transient relation instead of the physical table.
    let listing = explain(conn, sql).await?;
    let walks = classify(&listing, &SchemaView::default()).full_table_walks;
    if walks.len() == 1
        && walks
            .first()
            .is_some_and(|table| narrow_stream(sql, &plan, table, listing.main()))
    {
        return Ok(Some(plan));
    }
    for table in walks {
        let quoted = quote_identifier(&table);
        let mut columns = scope
            .query(conn, format!("PRAGMA table_info({quoted})"), ())
            .await?;
        let mut shadowed = false;
        let mut has_columns = false;
        while let Some(row) = columns.next().await? {
            has_columns = true;
            shadowed |= row.get::<String>(1)?.eq_ignore_ascii_case("rowid");
        }
        drop(columns);
        if !has_columns || shadowed {
            continue;
        }
        let probe = super::sql_schema::rowid_high_water_sql(&quoted);
        let Ok(mut size) = scope.query(conn, &probe, ()).await else {
            continue;
        };
        let Some(row) = size.next().await? else {
            continue;
        };
        let Some(high_water) = row.get::<Option<i64>>(0)? else {
            continue;
        };
        drop(size);
        if high_water < LARGE_ROWID {
            continue;
        }
        let mut indexes = scope
            .query(conn, format!("PRAGMA index_list({quoted})"), ())
            .await?;
        let mut names = Vec::new();
        while let Some(row) = indexes.next().await? {
            names.push(row.get::<String>(1)?);
        }
        drop(indexes);
        let mut indexed = Vec::new();
        for name in names {
            let name_arg = quote_identifier(&name);
            let mut info = scope
                .query(conn, format!("PRAGMA index_info({name_arg})"), ())
                .await?;
            let mut terms = Vec::new();
            while let Some(row) = info.next().await? {
                terms.push(
                    row.get::<Option<String>>(2)?
                        .unwrap_or_else(|| "expression".into()),
                );
            }
            indexed.push(format!("{name} ({})", terms.join(", ")));
        }
        let indexes = if indexed.is_empty() {
            "none".to_string()
        } else {
            indexed.join(", ")
        };
        return Err(DbError::ScanRefused(format!(
            "SQL query not run: it requires an unindexed full scan of {table} (max rowid {high_water}, a size estimate). Indexed columns: {indexes}. Narrow it with an indexed predicate or a rowid range, or use {opt_in} to run the scan under the normal SQL timeout."
        )));
    }
    Ok(Some(plan))
}

pub fn unindexed_scan(detail: &str) -> Option<&str> {
    detail
        .trim()
        .strip_prefix("SCAN ")
        .filter(|name| !name.contains(" USING "))
}

fn narrow_stream(
    sql: &str,
    plan: &[String],
    physical_table: &str,
    instructions: &[cairn_db::storage::plan_audit::Instr],
) -> bool {
    use turso_ast::{Cmd, Expr, Literal, OneSelect, SelectTable, Stmt};

    if !matches!(plan, [detail] if unindexed_scan(detail).is_some()) {
        return false;
    }
    let Ok(Some(Cmd::Stmt(Stmt::Select(select)))) =
        turso_parser::parser::Parser::new(sql.as_bytes()).next_cmd()
    else {
        return false;
    };
    if select.with.is_some() || !select.body.compounds.is_empty() {
        return false;
    }
    let Some(limit) = select.limit else {
        return false;
    };
    if limit.offset.is_some()
        || !matches!(limit.expr.as_ref(), Expr::Literal(Literal::Numeric(value))
            if value.parse::<usize>().is_ok_and(|n| n <= DB_SQL_MAX_LIMIT))
    {
        return false;
    }
    matches!(
        select.body.select,
        OneSelect::Select {
            distinctness: None,
            from: Some(from),
            where_clause: None,
            group_by: None,
            window_clause,
            ..
        } if from.joins.is_empty()
            && matches!(from.select.as_ref(), SelectTable::Table(table, ..) if table.name.as_str().eq_ignore_ascii_case(physical_table))
            && window_clause.is_empty()
    ) && instructions.windows(3).any(|window| {
        let [result, limit, step] = window else {
            return false;
        };
        result.opcode == "ResultRow"
            && limit.opcode == "DecrJumpZero"
            && matches!(step.opcode.as_str(), "Next" | "Prev")
            && limit.p2 > step.addr
            && instructions.iter().any(|start| {
                matches!(start.opcode.as_str(), "Rewind" | "Last")
                    && start.p1 == step.p1
                    && start.addr + 1 == step.p2
                    && start.p2 == limit.p2
            })
    })
}

#[derive(Debug, Clone, PartialEq)]
pub struct TypedRows {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub more: bool,
}

pub async fn read_typed_rows(
    db: &dyn SqlSource,
    read: cairn_core_base::storage::AdHocRead,
    sql: &str,
    max_rows: usize,
) -> cairn_core_base::storage::DbResult<TypedRows> {
    let window = SqlRowsWindow {
        offset: 0,
        limit: max_rows,
        max_bytes: usize::MAX,
    };
    read_sql_rows_window(db, read, sql, window, false)
        .await
        .map(|read| TypedRows {
            more: read.value.cut.is_some(),
            columns: read.value.columns,
            rows: read.value.rows,
        })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SqlRowsWindow {
    pub offset: usize,
    pub limit: usize,
    pub max_bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlRowsCut {
    RowLimit,
    ByteBudget,
}

impl SqlRowsCut {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::RowLimit => "rowLimit",
            Self::ByteBudget => "byteBudget",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SqlRowsPage {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub cut: Option<SqlRowsCut>,
}

pub fn sql_value_bytes(value: &Value) -> usize {
    match value {
        Value::Text(text) => text.len(),
        Value::Blob(bytes) => bytes.len(),
        Value::Null | Value::Integer(_) | Value::Real(_) => 8,
    }
}

pub async fn read_sql_rows_window(
    db: &dyn SqlSource,
    read: cairn_core_base::storage::AdHocRead,
    sql: &str,
    window: SqlRowsWindow,
    check_scan: bool,
) -> cairn_core_base::storage::DbResult<cairn_core_base::storage::AdHoc<SqlRowsPage>> {
    let sql = sql.trim().trim_end_matches(';').trim().to_string();
    let scope = db.scope();
    db.local()
        .read_ad_hoc(read, move |conn| {
            let (sql, scope) = (sql.clone(), scope.clone());
            Box::pin(async move {
                enter_query_only(conn).await;
                if check_scan {
                    guard_scan(conn, &scope, &sql, "{ allowScan: true }").await?;
                }
                let mut rows = scope.query(conn, &sql, ()).await?;
                let columns = rows.column_names();
                let mut kept = Vec::new();
                let mut skipped = 0usize;
                let mut bytes = 0usize;
                let mut cut = None;
                while let Some(row) = rows.next().await? {
                    if skipped < window.offset {
                        skipped += 1;
                        continue;
                    }
                    if kept.len() == window.limit {
                        cut = Some(SqlRowsCut::RowLimit);
                        break;
                    }
                    let mut values = Vec::with_capacity(row.column_count());
                    let mut row_bytes = 0usize;
                    for index in 0..row.column_count() {
                        let value = row.get_value(index)?;
                        row_bytes = row_bytes.saturating_add(sql_value_bytes(&value));
                        values.push(value);
                    }
                    if bytes.saturating_add(row_bytes) > window.max_bytes {
                        cut = Some(SqlRowsCut::ByteBudget);
                        break;
                    }
                    bytes += row_bytes;
                    kept.push(values);
                }
                Ok(SqlRowsPage {
                    columns,
                    rows: kept,
                    cut,
                })
            })
        })
        .await
}

pub const TYPED_SQL_MAX_BYTES: usize = 4 * 1024 * 1024;

pub const JS_SQL_ROW_LIMIT: usize = 10_000;
pub const JS_SQL_ROW_OBJECT_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedSqlRead {
    pub target: String,
    pub sql: String,
    pub offset: usize,
    pub limit: Option<usize>,
    pub max_bytes: Option<usize>,
    pub allow_scan: bool,
}

impl TypedSqlRead {
    pub fn window(&self) -> SqlRowsWindow {
        SqlRowsWindow {
            offset: self.offset,
            limit: self.limit.unwrap_or(JS_SQL_ROW_LIMIT).min(JS_SQL_ROW_LIMIT),
            max_bytes: self
                .max_bytes
                .unwrap_or(TYPED_SQL_MAX_BYTES)
                .min(TYPED_SQL_MAX_BYTES),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TypedSqlRows {
    pub database: String,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub window: SqlRowsWindow,
    pub cut: Option<SqlRowsCut>,
    pub elapsed: std::time::Duration,
    pub notes: Vec<String>,
}

impl TypedSqlRows {
    pub fn to_js_json(&self) -> serde_json::Value {
        let rows: Vec<serde_json::Value> = self
            .rows
            .iter()
            .map(|row| row.iter().cloned().map(sql_value_to_js_json).collect())
            .collect();
        serde_json::json!({
            "database": self.database,
            "columns": self.columns,
            "rows": rows,
            "offset": self.window.offset,
            "limit": self.window.limit,
            "maxBytes": self.window.max_bytes,
            "hasMore": self.cut.is_some(),
            "cut": self.cut.map(SqlRowsCut::as_str),
            "elapsedMs": u64::try_from(self.elapsed.as_millis()).unwrap_or(u64::MAX),
            "notes": self.notes,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypedSqlErrorKind {
    Refused,
    BoundExceeded,
    Maintenance,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedSqlError {
    pub kind: TypedSqlErrorKind,
    pub message: String,
}

impl TypedSqlError {
    pub fn refused(message: impl Into<String>) -> Self {
        Self {
            kind: TypedSqlErrorKind::Refused,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for TypedSqlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

pub const JS_MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;

pub fn sql_value_to_js_json(value: Value) -> serde_json::Value {
    match value {
        Value::Integer(value) if !(-JS_MAX_SAFE_INTEGER..=JS_MAX_SAFE_INTEGER).contains(&value) => {
            serde_json::json!({ "$integer": value.to_string() })
        }
        value => sql_value_to_json(value),
    }
}

pub fn maintenance_interruption(
    elapsed: std::time::Duration,
    attempts: usize,
    still_closed_after: Option<std::time::Duration>,
) -> String {
    match still_closed_after {
        Some(waited) => format!(
            "SQL read interrupted by database maintenance (a log fold) after {elapsed:.1?}, and \
             the database was still closed for maintenance {waited:.1?} later; no partial \
             result was kept."
        ),
        None if attempts >= 2 => format!(
            "SQL read interrupted twice by database maintenance (log folds) after \
             {elapsed:.1?}; no partial result was kept."
        ),
        None => format!(
            "SQL read interrupted by database maintenance (a log fold) after {elapsed:.1?}; no \
             partial result was kept."
        ),
    }
}

pub fn maintenance_retry_note(retry: &cairn_core_base::storage::MaintenanceRetry) -> String {
    format!(
        "Interrupted at {:.1?} by database maintenance (a log fold) and run again after it; \
         that added {:.1?}. The rows below are from the second, complete run.",
        retry.interrupted_after, retry.added
    )
}

pub fn sql_value_to_json(value: Value) -> serde_json::Value {
    match value {
        Value::Null => serde_json::Value::Null,
        Value::Integer(value) => serde_json::json!(value),
        Value::Real(value) if value.is_finite() => serde_json::json!(value),
        Value::Real(value) => serde_json::json!({
            "$real": if value.is_nan() {
                "NaN"
            } else if value.is_sign_positive() {
                "Infinity"
            } else {
                "-Infinity"
            }
        }),
        Value::Text(value) => serde_json::Value::String(value),
        Value::Blob(bytes) => serde_json::json!({
            "$blob": {
                "encoding": "base64",
                "data": base64::engine::general_purpose::STANDARD.encode(bytes),
            }
        }),
    }
}

pub const BLOB_HEX_PREFIX_BYTES: usize = 8;

pub fn render_sql_value(value: Value, limits: ReadLimits) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Integer(value) => value.to_string(),
        Value::Real(value) => value.to_string(),
        Value::Text(value) => escape_sql_text(&value),
        Value::Blob(bytes) => {
            let shown = match limits {
                ReadLimits::Paged => bytes.len().min(BLOB_HEX_PREFIX_BYTES),
                ReadLimits::Whole => bytes.len(),
            };
            let prefix = bytes[..shown]
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            if prefix.is_empty() {
                format!("<blob {} bytes>", bytes.len())
            } else {
                format!("<blob {} bytes hex={}>", bytes.len(), prefix)
            }
        }
    }
}

pub fn escape_sql_text(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('\t', "\\t")
        .replace('\r', "\\r")
        .replace('\n', "\\n")
}
