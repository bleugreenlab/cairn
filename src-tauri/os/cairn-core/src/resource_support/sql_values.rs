//! Database values as a read renders them, and the query-only connection guard
//! every database read projection enters.

use base64::Engine;
use cairn_db::turso::Value;

use crate::resource_support::paging::ReadLimits;

pub const DB_SQL_DEFAULT_LIMIT: usize = 100;

pub const DB_SQL_MAX_LIMIT: usize = 1_000;

/// Best-effort connection guard for every database read projection. The SQL
/// validator (for `?sql=`), the row engine's generated SELECTs, and the read
/// transaction are the durable safety layers; `query_only` prevents accidental
/// writes if Turso supports the SQLite pragma in this build.
///
/// It also leaves the read out of the plan audit: `cairn://db` SQL, which an
/// agent wrote or the row engine built from its filters, is an ad hoc scan by
/// the reader's choice, not a defect in the codebase.
pub async fn enter_query_only(conn: &cairn_core_base::storage::TrackedConnection) {
    conn.exempt_from_plan_audit();
    let _ = conn.execute("PRAGMA query_only = ON", ()).await;
}

/// An agent SQL read's rows as values rather than a rendering.
#[derive(Debug, Clone, PartialEq)]
pub struct TypedRows {
    pub columns: Vec<String>,
    /// The first `max_rows` rows.
    pub rows: Vec<Vec<Value>>,
    /// Whether another row followed them.
    pub more: bool,
}

/// The typed form of an agent's `cairn://db?sql=` read: the same statement,
/// on a query-only connection, under the same [`AdHocRead`] (the requester's
/// bound and name, which the cut and the gate watch report). Apply the
/// read-only policy first, as the renderer does; this only runs it. The read
/// stops after `max_rows + 1` rows, so the snapshot closes as soon as the
/// answer is known.
pub async fn read_typed_rows(
    db: &cairn_core_base::storage::LocalDb,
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

/// Which rows of a statement's result a typed read keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SqlRowsWindow {
    /// Leading rows stepped over and dropped.
    pub offset: usize,
    /// Most rows kept.
    pub limit: usize,
    /// Most [`sql_value_bytes`] the kept rows may hold together.
    pub max_bytes: usize,
}

/// Why a typed read kept fewer rows than its statement returns. A read with no
/// cut holds every row past its offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlRowsCut {
    /// Another row followed the window's `limit`.
    RowLimit,
    /// The next row would have taken the kept rows past `max_bytes`.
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

/// The rows one window of a statement kept.
#[derive(Debug, Clone, PartialEq)]
pub struct SqlRowsPage {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub cut: Option<SqlRowsCut>,
}

/// The size a value counts against a window's byte budget: its text or blob
/// bytes, and 8 for a number or `NULL`.
pub fn sql_value_bytes(value: &Value) -> usize {
    match value {
        Value::Text(text) => text.len(),
        Value::Blob(bytes) => bytes.len(),
        Value::Null | Value::Integer(_) | Value::Real(_) => 8,
    }
}

/// Run `sql` on a query-only connection under `read` and keep `window` of its
/// rows. It never steps past the first row it does not keep, so the snapshot
/// closes as soon as the window is known; no total is counted.
pub async fn read_sql_rows_window(
    db: &cairn_core_base::storage::LocalDb,
    read: cairn_core_base::storage::AdHocRead,
    sql: &str,
    window: SqlRowsWindow,
) -> cairn_core_base::storage::DbResult<cairn_core_base::storage::AdHoc<SqlRowsPage>> {
    let sql = sql.trim().trim_end_matches(';').trim().to_string();
    db.read_ad_hoc(read, move |conn| {
        let sql = sql.clone();
        Box::pin(async move {
            enter_query_only(conn).await;
            let mut rows = conn.query(&sql, ()).await?;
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

/// The most bytes ([`sql_value_bytes`]) one typed SQL read returns.
pub const TYPED_SQL_MAX_BYTES: usize = 4 * 1024 * 1024;

/// A typed SQL read from code, such as a JS cell's `db(sql)`: the same targets,
/// read-only policy, time bound and row limits as `?sql=` on a database URI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedSqlRead {
    /// The database: `cairn://db`, a thread's `.../db`, or a relative form of
    /// one (`cairn:~/db`, `cairn:@/...`), resolved against the requester as a
    /// read of it is. It carries no query: the statement is [`Self::sql`].
    pub target: String,
    /// The statement, literal: it is never URL-decoded.
    pub sql: String,
    pub offset: usize,
    /// `None` is [`DB_SQL_DEFAULT_LIMIT`]; a larger value is clamped to
    /// [`DB_SQL_MAX_LIMIT`], and the answer reports the limit applied.
    pub limit: Option<usize>,
    /// `None` is [`TYPED_SQL_MAX_BYTES`]; a larger value is clamped to it.
    pub max_bytes: Option<usize>,
}

impl TypedSqlRead {
    pub fn window(&self) -> SqlRowsWindow {
        SqlRowsWindow {
            offset: self.offset,
            limit: self
                .limit
                .unwrap_or(DB_SQL_DEFAULT_LIMIT)
                .min(DB_SQL_MAX_LIMIT),
            max_bytes: self
                .max_bytes
                .unwrap_or(TYPED_SQL_MAX_BYTES)
                .min(TYPED_SQL_MAX_BYTES),
        }
    }
}

/// What a [`TypedSqlRead`] answered.
#[derive(Debug, Clone, PartialEq)]
pub struct TypedSqlRows {
    /// The canonical URI of the database read.
    pub database: String,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    /// The window applied, after clamping.
    pub window: SqlRowsWindow,
    /// Why rows past these were not returned; `None` when these are all of
    /// them.
    pub cut: Option<SqlRowsCut>,
    pub elapsed: std::time::Duration,
    /// What the reader should know about how the read ran, such as a
    /// maintenance retry.
    pub notes: Vec<String>,
}

impl TypedSqlRows {
    /// The answer as JSON for a JS caller, values under [`sql_value_to_js_json`]:
    /// `{database, columns, rows, offset, limit, maxBytes, hasMore, cut,
    /// elapsedMs, notes}`. Rows are arrays in `columns` order, so duplicate
    /// column names keep every value.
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

/// Why a [`TypedSqlRead`] produced no rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypedSqlErrorKind {
    /// Refused before it ran: not a database target, a statement the
    /// read-only policy does not admit, or a thread database not created.
    Refused,
    /// Ran past the agent SQL read bound and was cut.
    BoundExceeded,
    /// Database maintenance kept it from finishing; nothing partial was kept.
    Maintenance,
    /// The database refused or failed the statement.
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

/// The largest integer a JS number holds exactly (`Number.MAX_SAFE_INTEGER`).
pub const JS_MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;

/// A value as JSON a JS caller parses without losing anything. As
/// [`sql_value_to_json`], except that an integer outside
/// ±[`JS_MAX_SAFE_INTEGER`] is `{"$integer": "<decimal>"}`, exact for
/// `BigInt(...)`, where a JSON number would round. A finite real is a JSON
/// number written as the shortest decimal that parses back to the same `f64`,
/// so it is exact as a JS number.
pub fn sql_value_to_js_json(value: Value) -> serde_json::Value {
    match value {
        Value::Integer(value) if !(-JS_MAX_SAFE_INTEGER..=JS_MAX_SAFE_INTEGER).contains(&value) => {
            serde_json::json!({ "$integer": value.to_string() })
        }
        value => sql_value_to_json(value),
    }
}

/// The opening of what a reader is told when database maintenance kept an
/// ad hoc read from finishing (`DbError::ReadInterruptedForMaintenance`):
/// what happened and that nothing partial was kept. Each surface follows it
/// with its own way to narrow the read.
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

/// The note a reply carries when a fold interrupted its read and the read
/// then ran again and completed.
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

/// How many leading bytes of a blob a model's text cell shows as hex.
pub const BLOB_HEX_PREFIX_BYTES: usize = 8;

/// A value as one escaped text cell. A model sees a blob's length and its
/// first [`BLOB_HEX_PREFIX_BYTES`] bytes; any other reader sees every byte.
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
