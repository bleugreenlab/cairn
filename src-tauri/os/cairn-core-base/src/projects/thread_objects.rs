use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::Value;
use serde_json::{json, Value as Json};

use crate::storage::retention::thread_object_name;
use crate::storage::{DbError, DbResult, LocalDb, RowExt};

const DROP_BUDGET: Duration = Duration::from_secs(2);

pub(super) struct SchemaEntry {
    pub(super) kind: String,
    pub(super) table: String,
    pub(super) sql: Option<String>,
}

pub(super) async fn schema_entries(
    conn: &TrackedConnection,
) -> DbResult<HashMap<String, SchemaEntry>> {
    let mut rows = conn
        .query(
            "SELECT name, type, tbl_name, sql FROM main.sqlite_schema
             WHERE name LIKE 'thread_obj_%' ORDER BY rowid",
            (),
        )
        .await?;
    let mut entries = HashMap::new();
    while let Some(row) = rows.next().await? {
        entries.insert(
            row.text(0)?,
            SchemaEntry {
                kind: row.text(1)?,
                table: row.text(2)?,
                sql: row.opt_text(3)?,
            },
        );
    }
    Ok(entries)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ThreadObject {
    pub(super) n: i64,
    pub(super) thread_id: String,
    pub(super) kind: String,
    pub(super) name: String,
    pub(super) of_table: Option<i64>,
    pub(super) sql: String,
}

pub(super) async fn inventory(
    conn: &TrackedConnection,
    project_id: &str,
) -> DbResult<Vec<ThreadObject>> {
    let mut schema = schema_entries(conn).await?;
    let mut rows = conn
        .query(
            "SELECT n, thread_id, kind, name, of_table FROM thread_objects
             WHERE thread_id IN (SELECT id FROM threads WHERE project_id = ?1) ORDER BY n",
            (project_id,),
        )
        .await?;
    let mut objects = Vec::new();
    while let Some(row) = rows.next().await? {
        let (n, kind, of_table) = (row.i64(0)?, row.text(2)?, row.opt_i64(4)?);
        let physical = thread_object_name(n);
        let attached = thread_object_name(of_table.unwrap_or(n));
        let sql = schema
            .remove(&physical)
            .filter(|entry| entry.kind == kind && entry.table.eq_ignore_ascii_case(&attached))
            .and_then(|entry| entry.sql)
            .ok_or_else(|| {
                DbError::Internal(format!(
                    "thread object {n} is registered as a {kind} on {attached}, but the schema has no such {physical}"
                ))
            })?;
        objects.push(ThreadObject {
            n,
            thread_id: row.text(1)?,
            kind,
            name: row.text(3)?,
            of_table,
            sql,
        });
    }
    Ok(objects)
}

pub fn encode_cell(value: &Value) -> Json {
    match value {
        Value::Null => Json::Null,
        Value::Integer(n) => Json::from(*n),
        // WHY: serde_json may parse a float one bit off, and JSON has no infinity.
        Value::Real(n) => json!({ "real": format!("{n:?}") }),
        Value::Text(text) => Json::String(text.clone()),
        Value::Blob(bytes) => json!({ "blob": STANDARD.encode(bytes) }),
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub fn decode_cell(cell: &Json) -> Option<Value> {
    match cell {
        Json::Null => Some(Value::Null),
        Json::Number(n) => n.as_i64().map(Value::Integer),
        Json::String(text) => Some(Value::Text(text.clone())),
        Json::Object(tagged) if tagged.len() == 1 => {
            let (tag, text) = tagged.iter().next()?;
            match tag.as_str() {
                "real" => text.as_str()?.parse().ok().map(Value::Real),
                "blob" => STANDARD.decode(text.as_str()?).ok().map(Value::Blob),
                _ => None,
            }
        }
        _ => None,
    }
}

pub async fn retire(conn: &TrackedConnection, thread_ids: &[String]) -> DbResult<()> {
    for thread_id in thread_ids {
        conn.execute(
            "INSERT INTO thread_object_drops(n, kind, requested_at)
             SELECT n, kind, unixepoch() FROM thread_objects WHERE thread_id = ?1",
            (thread_id.as_str(),),
        )
        .await?;
    }
    Ok(())
}

pub async fn drop_retired(db: &LocalDb) -> DbResult<usize> {
    let owed = db
        .query_opt_i64("SELECT COUNT(*) FROM thread_object_drops", ())
        .await?
        .and_then(|count| usize::try_from(count).ok())
        .and_then(NonZeroUsize::new);
    let Some(owed) = owed else {
        return Ok(0);
    };
    db.schema_change(
        owed,
        |conn| Box::pin(async move { drop_owed(conn).await }),
        DROP_BUDGET,
    )
    .await
}

async fn drop_owed(conn: &TrackedConnection) -> DbResult<usize> {
    let mut owed = Vec::new();
    let mut rows = conn
        .query("SELECT n, kind FROM thread_object_drops ORDER BY n", ())
        .await?;
    while let Some(row) = rows.next().await? {
        owed.push((row.i64(0)?, row.text(1)?));
    }
    drop(rows);

    let schema = schema_entries(conn).await?;
    let mut settled = Vec::new();
    let mut present: HashMap<String, Vec<String>> = HashMap::new();
    for (n, kind) in owed {
        let name = thread_object_name(n);
        match schema.get(&name) {
            Some(entry) if entry.kind != kind => {
                log::error!(
                    "{name} is a {}, but its deletion recorded a {kind}; it is kept",
                    entry.kind
                );
                continue;
            }
            Some(_) => present.entry(kind).or_default().push(name),
            None => {}
        }
        settled.push(n);
    }
    for (kind, keyword) in [("trigger", "TRIGGER"), ("view", "VIEW"), ("index", "INDEX")] {
        for name in present.remove(kind).unwrap_or_default() {
            conn.execute(&format!("DROP {keyword} main.{name}"), ())
                .await?;
        }
    }
    drop_tables(conn, present.remove("table").unwrap_or_default()).await?;
    for n in &settled {
        conn.execute("DELETE FROM thread_object_drops WHERE n = ?1", (*n,))
            .await?;
    }
    Ok(settled.len())
}

struct ForeignKey {
    child: String,
    parent: String,
    columns: Vec<String>,
}

async fn foreign_keys(conn: &TrackedConnection, tables: &[String]) -> DbResult<Vec<ForeignKey>> {
    let mut keys: Vec<ForeignKey> = Vec::new();
    for table in tables {
        let mut rows = conn
            .query(
                &format!(
                    "SELECT id, \"table\", \"from\" FROM pragma_foreign_key_list('{table}') ORDER BY id, seq"
                ),
                (),
            )
            .await?;
        let mut current = None;
        while let Some(row) = rows.next().await? {
            let id = row.i64(0)?;
            if current != Some(id) {
                current = Some(id);
                keys.push(ForeignKey {
                    child: table.clone(),
                    parent: row.text(1)?.to_ascii_lowercase(),
                    columns: Vec::new(),
                });
            }
            if let Some(key) = keys.last_mut() {
                key.columns.push(row.text(2)?);
            }
        }
    }
    Ok(keys)
}

// WHY: Turso scans every referencing table once per row of a table it drops, so a parent goes
// after its children. The scan cannot be interrupted, so the schema budget does not bound it.
async fn drop_tables(conn: &TrackedConnection, mut tables: Vec<String>) -> DbResult<()> {
    // WHY: without deferral Turso refuses to drop a table whose rows reference each other through
    // an ON DELETE RESTRICT key.
    conn.execute("PRAGMA defer_foreign_keys = ON", ()).await?;
    let keys = foreign_keys(conn, &tables).await?;
    let mut emptied = false;
    while !tables.is_empty() {
        let remaining: HashSet<&str> = tables.iter().map(String::as_str).collect();
        let unreferenced = tables.iter().position(|table| {
            !keys.iter().any(|key| {
                key.parent == *table
                    && key.child != *table
                    && remaining.contains(key.child.as_str())
            })
        });
        if unreferenced.is_none() && !emptied {
            empty_tables(conn, &tables, &keys).await?;
            emptied = true;
        }
        let table = tables.remove(unreferenced.unwrap_or(0));
        conn.execute(&format!("DROP TABLE main.{table}"), ())
            .await?;
    }
    Ok(())
}

// WHY: tables that reference each other have no children-first order. Indexing their keys keeps
// emptying them linear, and an empty table costs its parent's drop nothing.
async fn empty_tables(
    conn: &TrackedConnection,
    tables: &[String],
    keys: &[ForeignKey],
) -> DbResult<()> {
    for (index, key) in keys
        .iter()
        .filter(|key| tables.contains(&key.child))
        .enumerate()
    {
        let columns = key
            .columns
            .iter()
            .map(|column| format!("\"{}\"", column.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(", ");
        conn.execute(
            &format!(
                "CREATE INDEX main.thread_object_drop_{index} ON {}({columns})",
                key.child
            ),
            (),
        )
        .await?;
    }
    for table in tables {
        conn.execute(&format!("DELETE FROM main.{table}"), ())
            .await
            .map_err(|error| DbError::Internal(format!("emptying {table}: {error}")))?;
    }
    Ok(())
}
