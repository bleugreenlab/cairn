//! Thread-database rows as search documents.
//!
//! The index lives in `cairn-db`, which cannot open a thread's store, so it
//! reads them through [`ThreadRowSource`], implemented here over the cached
//! stores and registered on the index at startup. Writes reach the index
//! through the main database's outbox, which [`super::db_store::apply_write`]
//! fills after each commit.

use cairn_db::storage::{ThreadRowDoc, ThreadRowSource, THREAD_ROWS_OUTBOX_TABLE};
use cairn_db::turso::Value;

use crate::resource_support::sql_rows::coerce_for_column;
use crate::resource_support::sql_rows::load_shape;
use crate::resource_support::sql_rows::pk_segment;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_core_base::threads::db_schema::{quote_identifier, CATALOG_TABLE_PREDICATE};

/// Keys per `IN (...)` read of a table.
const KEY_CHUNK: usize = 500;

/// Reads thread stores for the search index.
pub struct ThreadStoreRows;

async fn store(thread_id: &str) -> DbResult<Option<std::sync::Arc<LocalDb>>> {
    cairn_core_base::threads::store::open_existing(thread_id)
        .await
        .map_err(DbError::Search)
}

#[async_trait::async_trait]
impl ThreadRowSource for ThreadStoreRows {
    async fn tables(&self, thread_id: &str) -> DbResult<Vec<String>> {
        let Some(db) = store(thread_id).await? else {
            return Ok(Vec::new());
        };
        let names = db
            .query_all(
                format!(
                    "SELECT name FROM sqlite_schema
                     WHERE {CATALOG_TABLE_PREDICATE} AND substr(name, 1, 8) <> '__turso_'
                     ORDER BY name"
                ),
                (),
                |row| row.text(0),
            )
            .await?;
        let mut tables = Vec::with_capacity(names.len());
        for name in names {
            // Only rows with an address are hits: a table needs a
            // single-column primary key for a row URI to resolve.
            if load_shape(&db, &name)
                .await?
                .is_some_and(|shape| shape.primary_key().is_some())
            {
                tables.push(name);
            }
        }
        Ok(tables)
    }

    async fn rows(
        &self,
        thread_id: &str,
        table: &str,
        pks: Option<&[String]>,
    ) -> DbResult<Vec<ThreadRowDoc>> {
        let Some(db) = store(thread_id).await? else {
            return Ok(Vec::new());
        };
        let Some(shape) = load_shape(&db, table).await? else {
            return Ok(Vec::new());
        };
        let Some(pk) = shape.primary_key().cloned() else {
            return Ok(Vec::new());
        };
        let time = shape
            .column("ts")
            .or_else(|| shape.column("created_at"))
            .map(|column| column.name.clone());
        // The key, the time column, then every other column; the body keeps
        // whichever of those hold text.
        let mut columns = vec![pk.name.clone()];
        columns.extend(time.clone());
        columns.extend(
            shape
                .columns
                .iter()
                .map(|column| column.name.clone())
                .filter(|name| *name != pk.name && Some(name) != time.as_ref()),
        );
        let select = format!(
            "SELECT {} FROM {}",
            columns
                .iter()
                .map(|name| quote_identifier(name))
                .collect::<Vec<_>>()
                .join(", "),
            quote_identifier(table)
        );
        let body_from = 1 + usize::from(time.is_some());
        let read = |sql: String, params: Vec<Value>| {
            let columns = columns.clone();
            let table = table.to_string();
            let has_time = time.is_some();
            db.query_all(sql, params, move |row| {
                let Some(pk) = pk_segment(&row.get_value(0)?) else {
                    return Ok(None);
                };
                let created_at = if has_time {
                    parse_time(&row.get_value(1)?)
                } else {
                    None
                };
                let mut body = Vec::new();
                for (index, name) in columns.iter().enumerate().skip(body_from) {
                    if let Value::Text(text) = row.get_value(index)? {
                        body.push(format!("{name}: {text}"));
                    }
                }
                Ok(Some(ThreadRowDoc {
                    table: table.clone(),
                    pk,
                    body: body.join("\n"),
                    created_at,
                }))
            })
        };
        let mut rows = Vec::new();
        match pks {
            None => rows.extend(read(select, Vec::new()).await?.into_iter().flatten()),
            Some(pks) => {
                for chunk in pks.chunks(KEY_CHUNK) {
                    let placeholders = (1..=chunk.len())
                        .map(|index| format!("?{index}"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let sql = format!(
                        "{select} WHERE {} IN ({placeholders})",
                        quote_identifier(&pk.name)
                    );
                    let params = chunk
                        .iter()
                        .map(|key| coerce_for_column(&pk.decl_type, key))
                        .collect();
                    rows.extend(read(sql, params).await?.into_iter().flatten());
                }
            }
        }
        Ok(rows)
    }
}

/// A `ts` or `created_at` value as epoch seconds: an integer in seconds or
/// milliseconds (thread tables are written by agent SQL, which stamps either),
/// or RFC 3339 / SQLite `YYYY-MM-DD HH:MM:SS` text.
fn parse_time(value: &Value) -> Option<i64> {
    use cairn_db::storage::epoch_seconds;
    match value {
        Value::Integer(value) => Some(epoch_seconds(*value)),
        Value::Real(value) => Some(epoch_seconds(*value as i64)),
        Value::Text(text) => {
            let text = text.trim();
            text.parse::<i64>()
                .ok()
                .map(epoch_seconds)
                .or_else(|| {
                    chrono::DateTime::parse_from_rfc3339(text)
                        .ok()
                        .map(|time| time.timestamp())
                })
                .or_else(|| {
                    ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"]
                        .iter()
                        .find_map(|format| chrono::NaiveDateTime::parse_from_str(text, format).ok())
                        .map(|time| time.and_utc().timestamp())
                })
        }
        _ => None,
    }
}

/// What a committed thread-database write asks the index to do, as outbox
/// `(source_id, op)` pairs.
#[derive(Debug, Default)]
pub(super) struct RowIndexing {
    entries: Vec<(String, &'static str)>,
}

impl RowIndexing {
    /// One named row changed.
    pub(super) fn row(&mut self, thread_id: &str, table: &str, key: &str, deleted: bool) {
        self.push(
            format!("{thread_id}:{table}:{key}"),
            if deleted { "delete" } else { "upsert" },
        );
    }

    /// Rows of `table` changed that the write cannot name.
    pub(super) fn table(&mut self, thread_id: &str, table: &str) {
        self.push(format!("{thread_id}:{table}"), "resync");
    }

    /// Anything in the thread may have changed (DDL, or SQL whose table could
    /// not be read).
    pub(super) fn thread(&mut self, thread_id: &str) {
        self.push(thread_id.to_string(), "resync");
    }

    fn push(&mut self, source_id: String, op: &'static str) {
        self.entries.retain(|(seen, _)| *seen != source_id);
        self.entries.push((source_id, op));
    }

    /// Queue the entries in the main database. The thread write has already
    /// committed, so a failure here is logged, not returned: the next rebuild
    /// (or the row's next write) brings the index back.
    pub(super) async fn enqueue(self, outbox: &LocalDb) {
        if self.entries.is_empty() {
            return;
        }
        let entries = self.entries;
        let queued = outbox
            .write(move |conn| {
                let entries = entries.clone();
                Box::pin(async move {
                    for (source_id, op) in entries {
                        conn.execute(
                            "INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
                             VALUES (lower(hex(randomblob(16))), ?1, ?2, 'thread_row', ?3, 'pending', unixepoch())",
                            cairn_db::turso::params![THREAD_ROWS_OUTBOX_TABLE, source_id, op],
                        )
                        .await?;
                    }
                    Ok(())
                })
            })
            .await;
        if let Err(error) = queued {
            tracing::warn!(%error, "search: thread rows were not queued for indexing");
        }
    }
}
