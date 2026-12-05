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
