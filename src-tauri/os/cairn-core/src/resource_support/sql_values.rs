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
    read_sql_rows_window(db, read, sql, window)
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
) -> cairn_core_base::storage::DbResult<cairn_core_base::storage::AdHoc<SqlRowsPage>> {
    let sql = sql.trim().trim_end_matches(';').trim().to_string();
    let scope = db.scope();
    db.local()
        .read_ad_hoc(read, move |conn| {
            let (sql, scope) = (sql.clone(), scope.clone());
            Box::pin(async move {
                enter_query_only(conn).await;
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
