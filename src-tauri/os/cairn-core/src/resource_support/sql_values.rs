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
pub async fn enter_query_only(conn: &crate::storage::TrackedConnection) {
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
    db: &crate::storage::LocalDb,
    read: crate::storage::AdHocRead,
    sql: &str,
    max_rows: usize,
) -> crate::storage::DbResult<TypedRows> {
    let sql = sql.trim().trim_end_matches(';').trim().to_string();
    db.read_ad_hoc(read, move |conn| {
        Box::pin(async move {
            enter_query_only(conn).await;
            let mut rows = conn.query(&sql, ()).await?;
            let columns = rows.column_names();
            let mut out = Vec::new();
            let mut more = false;
            while let Some(row) = rows.next().await? {
                if out.len() == max_rows {
                    more = true;
                    break;
                }
                let mut values = Vec::with_capacity(row.column_count());
                for index in 0..row.column_count() {
                    values.push(row.get_value(index)?);
                }
                out.push(values);
            }
            Ok(TypedRows {
                columns,
                rows: out,
                more,
            })
        })
    })
    .await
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
