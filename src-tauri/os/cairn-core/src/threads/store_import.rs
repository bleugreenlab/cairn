use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_core_base::threads::store;
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::{params, Value};
use serde::Serialize;
use sha2::{Digest, Sha256};

use super::namespace::restore::{
    describe_objects, parse_object, read_table, restore_objects, ObjectSource, TableRows,
};
use super::namespace::{Object, ObjectKind, Starter};

static HELD: Mutex<BTreeMap<String, String>> = Mutex::new(BTreeMap::new());

fn held() -> std::sync::MutexGuard<'static, BTreeMap<String, String>> {
    HELD.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub fn held_reason(thread_id: &str) -> Option<String> {
    held().get(thread_id).cloned()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableReceipt {
    pub rows: usize,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ImportedStore {
    pub thread_id: String,
    pub tables: BTreeMap<String, TableReceipt>,
    pub rows: usize,
    pub file_bytes: u64,
    pub open_ms: u128,
    pub copy_ms: u128,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct StoreImportReport {
    pub imported: Vec<ImportedStore>,
    pub held: BTreeMap<String, String>,
    pub blank: Vec<String>,
    pub unowned: Vec<String>,
}

struct StoreSource {
    starters: Vec<(Starter, TableRows)>,
    objects: Vec<ObjectSource>,
    shape: Vec<String>,
}

pub async fn import_stores(
    db: &LocalDb,
    dir: &Path,
    mut progress: impl FnMut(usize, usize),
) -> Result<StoreImportReport, String> {
    let threads = db
        .query_all(
            "SELECT t.id,
                    EXISTS (SELECT 1 FROM thread_intent i WHERE i.thread_id = t.id AND i.id = 1),
                    EXISTS (SELECT 1 FROM thread_store_imports s WHERE s.thread_id = t.id)
               FROM threads t ORDER BY t.created_at, t.id",
            (),
            |row| Ok((row.text(0)?, row.i64(1)? != 0, row.i64(2)? != 0)),
        )
        .await
        .map_err(|error| format!("the threads could not be listed: {error}"))?;
    let mut report = StoreImportReport {
        unowned: unowned_files(dir, &threads.iter().map(|(id, ..)| id.as_str()).collect()),
        ..StoreImportReport::default()
    };
    let mut waiting = Vec::new();
    for (thread_id, recorded, imported) in threads {
        let path = dir.join(format!("{thread_id}.db"));
        let on_disk = store::is_valid_thread_id(&thread_id) && path.is_file();
        if imported {
            if let Err(error) = set_aside(&path) {
                tracing::warn!(thread = %thread_id, %error, "an imported thread file could not be set aside");
            }
        } else if on_disk {
            waiting.push((thread_id, path));
        } else if recorded {
            continue;
        } else if store::is_valid_thread_id(&thread_id) && store::imported_path(&path).exists() {
            report.held.insert(
                thread_id.clone(),
                format!("its file is set aside as {thread_id}.db.imported, but this database never recorded importing it; rename the set back to {thread_id}.db"),
            );
        } else {
            db.execute(
                "INSERT INTO thread_intent(thread_id, id) VALUES (?1, 1)",
                (thread_id.as_str(),),
            )
            .await
            .map_err(|error| format!("thread {thread_id} could not be given a record: {error}"))?;
            tracing::warn!(thread = %thread_id, "a thread had neither a record nor a file; it starts with a blank record");
            report.blank.push(thread_id);
        }
    }
    let total = waiting.len();
    for (index, (thread_id, path)) in waiting.into_iter().enumerate() {
        progress(index + 1, total);
        match import_store(db, &thread_id, &path).await {
            Ok(imported) => report.imported.push(imported),
            Err(reason) => {
                tracing::error!(thread = %thread_id, %reason, "a thread's record was not moved into the database");
                report.held.insert(thread_id, reason);
            }
        }
    }
    held().clone_from(&report.held);
    Ok(report)
}

fn unowned_files(dir: &Path, threads: &BTreeSet<&str>) -> Vec<String> {
    let Ok(entries) = dir.read_dir() else {
        return Vec::new();
    };
    let mut unowned: Vec<String> = entries
        .flatten()
        .filter_map(|entry| Some(entry.file_name().to_str()?.strip_suffix(".db")?.to_owned()))
        .filter(|id| !threads.contains(id.as_str()))
        .collect();
    unowned.sort();
    unowned
}

async fn import_store(db: &LocalDb, thread_id: &str, path: &Path) -> Result<ImportedStore, String> {
    let started = Instant::now();
    let source = read_store(thread_id, path).await;
    store::close_path(path).await;
    let source = Arc::new(source?);
    let open_ms = started.elapsed().as_millis();
    let (file_hash, file_bytes) = hash_files(path).map_err(store::sanitize_error)?;

    let started = Instant::now();
    let tables = {
        let (source, thread_id) = (source.clone(), thread_id.to_owned());
        db.exclusive(move |conn| {
            let (source, thread_id, file_hash) =
                (source.clone(), thread_id.clone(), file_hash.clone());
            Box::pin(async move { copy(conn, &thread_id, &source, &file_hash).await })
        })
        .await
        .map_err(store::sanitize_error)?
    };
    let copy_ms = started.elapsed().as_millis();
    if let Err(error) = set_aside(path) {
        tracing::warn!(thread = %thread_id, %error, "an imported thread file could not be set aside");
    }
    Ok(ImportedStore {
        thread_id: thread_id.to_owned(),
        rows: tables.values().map(|table| table.rows).sum(),
        tables,
        file_bytes,
        open_ms,
        copy_ms,
    })
}

async fn read_store(thread_id: &str, path: &Path) -> Result<StoreSource, String> {
    let file = store::open_path(path.to_path_buf()).await?;
    if let Some(count) = store::unimported_rulings(&file, path)
        .await
        .map_err(store::sanitize_error)?
    {
        return Err(format!(
            "its file still holds {count} rulings that are not tenets yet"
        ));
    }
    let thread = thread_id.to_owned();
    file.read(move |conn| Box::pin(async move { read_source(conn, &thread).await }))
        .await
        .map_err(store::sanitize_error)
}

async fn read_source(conn: &TrackedConnection, thread_id: &str) -> DbResult<StoreSource> {
    conn.exempt_from_plan_audit();
    let mut starters = Vec::new();
    for starter in Starter::ALL {
        starters.push((
            starter,
            read_starter(conn, starter, starter.logical(), None).await?,
        ));
    }
    let (objects, logical) = read_objects(conn).await?;
    let shape = describe_objects(conn, &objects, |object| object.name.clone()).await?;
    let mut sources = Vec::with_capacity(objects.len());
    for (object, sql) in objects.into_iter().zip(logical) {
        let rows = match object.kind {
            ObjectKind::Table => Some(read_table(conn, &object.name).await?),
            _ => None,
        };
        sources.push(ObjectSource {
            thread: thread_id.to_owned(),
            logical: parse_object(&sql)?,
            object,
            rows,
        });
    }
    Ok(StoreSource {
        starters,
        objects: sources,
        shape,
    })
}

async fn read_objects(conn: &TrackedConnection) -> DbResult<(Vec<Object>, Vec<String>)> {
    let mut rows = conn
        .query(
            "SELECT type, name, tbl_name, sql FROM sqlite_schema ORDER BY rowid",
            (),
        )
        .await?;
    let mut found = Vec::new();
    while let Some(row) = rows.next().await? {
        let (kind, name, table) = (row.text(0)?, row.text(1)?, row.text(2)?);
        let folded = name.to_ascii_lowercase();
        let engine = folded.starts_with("sqlite_") || folded.starts_with("__turso");
        let ours = folded == "cairn_schema_migrations"
            || folded == "_cairn_arc_imports"
            || Starter::from_logical(&name).is_some()
            || (folded.starts_with("_cairn_") && kind != "table");
        if engine || ours {
            continue;
        }
        if folded.starts_with("_cairn_") {
            return Err(DbError::internal(format!(
                "its file holds `{name}`, a table of Cairn's that the database has no place for"
            )));
        }
        let Some(sql) = row.opt_text(3)? else {
            continue;
        };
        found.push((ObjectKind::from_schema(&kind)?, name, table, sql));
    }
    drop(rows);
    let rank = |kind: &ObjectKind| match kind {
        ObjectKind::Table => 0,
        ObjectKind::View => 1,
        ObjectKind::Index => 2,
        ObjectKind::Trigger => 3,
    };
    found.sort_by_key(|(kind, ..)| rank(kind));
    let mut objects: Vec<Object> = Vec::with_capacity(found.len());
    let mut logical = Vec::with_capacity(found.len());
    for (index, (kind, name, table, sql)) in found.into_iter().enumerate() {
        let of_table = match kind {
            ObjectKind::Table | ObjectKind::View => None,
            ObjectKind::Index | ObjectKind::Trigger => Some(
                objects
                    .iter()
                    .find(|owner| owner.name.eq_ignore_ascii_case(&table))
                    .ok_or_else(|| {
                        DbError::internal(format!(
                            "its {} `{name}` is attached to `{table}`, which is not one of its own tables",
                            kind.as_str()
                        ))
                    })?
                    .n,
            ),
        };
        objects.push(Object {
            n: index as i64 + 1,
            name,
            kind,
            of_table,
        });
        logical.push(sql);
    }
    Ok((objects, logical))
}

async fn read_starter(
    conn: &TrackedConnection,
    starter: Starter,
    table: &str,
    thread_id: Option<&str>,
) -> DbResult<TableRows> {
    let columns = starter.columns();
    let listed = columns
        .iter()
        .map(|column| format!("\"{column}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let mut found = match thread_id {
        Some(thread_id) => {
            conn.query(
                &format!("SELECT {listed} FROM {table} WHERE thread_id = ?1 ORDER BY id"),
                params![thread_id],
            )
            .await?
        }
        None => {
            conn.query(&format!("SELECT {listed} FROM {table} ORDER BY id"), ())
                .await?
        }
    };
    let mut rows = Vec::new();
    while let Some(row) = found.next().await? {
        let mut values = Vec::with_capacity(columns.len());
        for index in 0..columns.len() {
            values.push(row.get_value(index)?);
        }
        rows.push((row.i64(0)?, values));
    }
    Ok(TableRows {
        columns: columns.iter().map(|column| (*column).to_owned()).collect(),
        rows,
        sequence: None,
    })
}

async fn copy(
    conn: &TrackedConnection,
    thread_id: &str,
    source: &StoreSource,
    file_hash: &str,
) -> DbResult<BTreeMap<String, TableReceipt>> {
    conn.exempt_from_plan_audit();
    for (starter, rows) in &source.starters {
        insert_starter(conn, *starter, thread_id, rows).await?;
    }
    let restored = restore_objects(conn, &source.objects).await?;
    #[cfg(any(test, feature = "test-utils"))]
    corrupt(conn, thread_id).await?;

    let mut receipts = BTreeMap::new();
    for (starter, before) in &source.starters {
        let after = read_starter(conn, *starter, starter.physical(), Some(thread_id)).await?;
        receipts.insert(
            starter.logical().to_owned(),
            receipt(starter.logical(), before, &after)?,
        );
    }
    let mut objects = Vec::with_capacity(source.objects.len());
    for object in &source.objects {
        let copied = &restored[&object.object.n];
        if let Some(before) = &object.rows {
            let after = read_table(conn, &copied.physical_name()).await?;
            receipts.insert(copied.name.clone(), receipt(&copied.name, before, &after)?);
        }
        objects.push(copied.clone());
    }
    let shape = describe_objects(conn, &objects, Object::physical_name).await?;
    if shape != source.shape {
        let missing = source.shape.iter().find(|line| !shape.contains(line));
        let extra = shape.iter().find(|line| !source.shape.contains(line));
        return Err(DbError::internal(format!(
            "the copied schema differs from the file's: the file has {missing:?}, the copy has {extra:?}"
        )));
    }
    let total: usize = receipts.values().map(|receipt| receipt.rows).sum();
    let tables_json =
        serde_json::to_string(&receipts).map_err(|error| DbError::internal(error.to_string()))?;
    conn.execute(
        "INSERT INTO thread_store_imports(thread_id, file_hash, tables_json, rows, imported_at)
         VALUES (?1, ?2, ?3, ?4, unixepoch())",
        params![thread_id, file_hash, tables_json, total as i64],
    )
    .await?;
    Ok(receipts)
}

fn receipt(name: &str, before: &TableRows, after: &TableRows) -> DbResult<TableReceipt> {
    let sha256 = before.digest();
    if sha256 != after.digest() || before.sequence != after.sequence {
        return Err(DbError::internal(format!(
            "the copy of `{name}` does not match its file ({} rows there, {} copied)",
            before.rows.len(),
            after.rows.len()
        )));
    }
    Ok(TableReceipt {
        rows: before.rows.len(),
        sha256,
    })
}

async fn insert_starter(
    conn: &TrackedConnection,
    starter: Starter,
    thread_id: &str,
    rows: &TableRows,
) -> DbResult<()> {
    if starter == Starter::Intent && rows.rows.len() != 1 {
        return Err(DbError::internal(format!(
            "its file holds {} intent rows, not one",
            rows.rows.len()
        )));
    }
    // WHY: the cap trigger refuses any insert once ten lines are live, and patching `until` can
    // carry a thread past ten. So every line arrives expired and takes its own time afterwards.
    let expiry = (starter == Starter::Headlines)
        .then(|| rows.columns.iter().position(|column| column == "until"))
        .flatten();
    let now = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    let table = starter.physical();
    let mut names = vec!["thread_id".to_owned()];
    names.extend(rows.columns.iter().map(|column| format!("\"{column}\"")));
    let sql = format!(
        "INSERT INTO {table}({}) VALUES ({})",
        names.join(", "),
        vec!["?"; names.len()].join(", ")
    );
    let mut later = Vec::new();
    for (id, values) in &rows.rows {
        let mut bound = vec![Value::Text(thread_id.to_owned())];
        bound.extend(values.iter().cloned());
        if let Some(at) = expiry {
            if matches!(&values[at], Value::Text(until) if *until > now) {
                later.push((*id, values[at].clone()));
                bound[at + 1] = Value::Text(now.clone());
            }
        }
        conn.execute(&sql, bound).await?;
    }
    for (id, until) in later {
        conn.execute(
            "UPDATE thread_headlines SET until = ?1 WHERE thread_id = ?2 AND id = ?3",
            vec![until, Value::Text(thread_id.to_owned()), Value::Integer(id)],
        )
        .await?;
    }
    Ok(())
}

fn hash_files(path: &Path) -> std::io::Result<(String, u64)> {
    let mut hash = Sha256::new();
    let mut bytes = 0;
    let mut buffer = vec![0; 1 << 20];
    for member in store::sidecar_paths(path) {
        let mut file = match std::fs::File::open(&member) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                hash.update([0]);
                continue;
            }
            Err(error) => return Err(error),
        };
        hash.update([1]);
        hash.update(file.metadata()?.len().to_le_bytes());
        loop {
            let read = file.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            hash.update(&buffer[..read]);
            bytes += read as u64;
        }
    }
    Ok((format!("{:x}", hash.finalize()), bytes))
}

// WHY: the rows live in `-log`, and the next boot finishes an interrupted rename only while the
// `.db` still stands, so the `.db` moves last.
fn set_aside(path: &Path) -> Result<(), String> {
    let [main, sidecars @ ..] = store::sidecar_paths(path);
    let [aside, asides @ ..] = store::sidecar_paths(&store::imported_path(path));
    for (from, to) in sidecars
        .iter()
        .zip(&asides)
        .chain(std::iter::once((&main, &aside)))
    {
        if !from.exists() {
            continue;
        }
        if to.exists() {
            return Err(store::sanitize_error(format!(
                "{} already exists",
                to.display()
            )));
        }
        std::fs::rename(from, to).map_err(store::sanitize_error)?;
    }
    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub static CORRUPT: std::sync::LazyLock<Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(Mutex::default);

#[cfg(any(test, feature = "test-utils"))]
async fn corrupt(conn: &TrackedConnection, thread_id: &str) -> DbResult<()> {
    if CORRUPT.lock().unwrap().contains(thread_id) {
        conn.execute(
            "UPDATE thread_journal SET note = note || '!' WHERE thread_id = ?1 AND id = 1",
            params![thread_id],
        )
        .await?;
    }
    Ok(())
}
