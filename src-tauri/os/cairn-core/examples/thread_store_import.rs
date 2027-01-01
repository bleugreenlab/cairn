use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use cairn_core_base::resource_support::sql_schema::{overview_document, OverviewParams};
use cairn_core_base::storage::{LocalDb, MigrationRunner, TURSO_MIGRATIONS};
use cairn_core_base::threads::db_store::ThreadStore;
use cairn_core_base::threads::namespace::SqlSource;
use cairn_core_base::threads::store;
use cairn_core_base::threads::store_import::import_stores;
use cairn_db::storage::census::refuse_live_directory;
use cairn_db::turso::Value;
use serde_json::{json, Value as Json};

const USAGE: &str = "usage: thread_store_import <copied-stores-dir> <rows.json> <new-output-dir>";

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    cairn_checkenv::install_checkout_identity(env!("CARGO_MANIFEST_DIR"));
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.as_slice() {
        [stores, rows, out] => rehearse(stores.as_ref(), rows.as_ref(), out.as_ref()).await,
        _ => Err(USAGE.to_string()),
    };
    match result {
        Ok(report) => println!("{}", serde_json::to_string_pretty(&report).unwrap()),
        Err(error) => {
            eprintln!("thread_store_import: {error}");
            std::process::exit(1);
        }
    }
}

fn refuse_live_stores(stores: &Path) -> Result<PathBuf, String> {
    let stores = stores
        .canonicalize()
        .map_err(|error| format!("{}: {error}", stores.display()))?;
    let home = stores
        .parent()
        .and_then(Path::parent)
        .ok_or("the stores directory has no parent")?;
    refuse_live_directory(&home.join("cairn.db"))?;
    Ok(stores)
}

async fn rehearse(stores: &Path, rows: &Path, out: &Path) -> Result<Json, String> {
    let stores = refuse_live_stores(stores)?;
    std::fs::create_dir(out).map_err(|error| format!("{}: {error}", out.display()))?;
    refuse_live_directory(
        &out.canonicalize()
            .map_err(|error| error.to_string())?
            .join("rehearsal.db"),
    )?;
    let db = Arc::new(
        LocalDb::open(out.join("rehearsal.db"))
            .await
            .map_err(|error| error.to_string())?,
    );
    MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
        .run(&db)
        .await
        .map_err(|error| error.to_string())?;
    let rows: Json = serde_json::from_slice(&std::fs::read(rows).map_err(|e| e.to_string())?)
        .map_err(|error| error.to_string())?;
    for table in ["projects", "threads"] {
        seed(&db, table, &rows[table]).await?;
    }

    let started = Instant::now();
    let report = import_stores(&db, &stores, |position, of| {
        eprintln!("importing {position} of {of}");
    })
    .await?;
    let import_ms = started.elapsed().as_millis();
    let log_bytes = db.logical_log_bytes();
    let started = Instant::now();
    let fold = db
        .checkpoint(
            3,
            std::time::Duration::from_millis(200),
            cairn_db::storage::DrainBudget {
                per_open: std::time::Duration::from_millis(100),
                floor: std::time::Duration::from_secs(5),
                ceiling: std::time::Duration::from_secs(30),
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let fold_ms = started.elapsed().as_millis();

    let mut stores_read = Vec::new();
    for imported in &report.imported {
        let after = ThreadStore::open(&db, &imported.thread_id).await?;
        let mut line = json!({
            "thread": imported.thread_id,
            "fileBytes": imported.file_bytes,
            "openMs": imported.open_ms,
            "copyMs": imported.copy_ms,
            "rows": imported.rows,
            "tables": imported.tables,
            "after": timings(&after).await?,
        });
        let path = stores.join(format!("{}.db", imported.thread_id));
        let aside = store::sidecar_paths(&store::imported_path(&path));
        let probe = out.join(format!("{}.db", imported.thread_id));
        for (from, to) in aside.iter().zip(store::sidecar_paths(&probe)) {
            if from.exists() {
                std::fs::rename(from, to).map_err(|error| error.to_string())?;
            }
        }
        let before = store::open_path(probe.clone()).await?;
        line["before"] = timings(&before).await?;
        drop(before);
        store::close_path(&probe).await;
        stores_read.push(line);
    }
    Ok(json!({
        "importMs": import_ms,
        "logBytesBeforeFold": log_bytes,
        "foldMs": fold_ms,
        "foldSucceeded": fold.succeeded(),
        "imported": report.imported.len(),
        "rows": report.imported.iter().map(|store| store.rows).sum::<usize>(),
        "held": report.held,
        "blank": report.blank,
        "unowned": report.unowned,
        "stores": stores_read,
    }))
}

async fn timings(source: &dyn SqlSource) -> Result<Json, String> {
    let scope = source.scope();
    let started = Instant::now();
    source
        .local()
        .read(move |conn| {
            Box::pin(async move {
                let mut rows = scope
                    .query(conn, "SELECT * FROM journal ORDER BY id DESC LIMIT 20", ())
                    .await?;
                while rows.next().await?.is_some() {}
                Ok(())
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let rows_us = started.elapsed().as_micros();
    let started = Instant::now();
    let params = OverviewParams {
        table: None,
        offset: 0,
        limit: Some(40),
        described: false,
    };
    overview_document(source, &params, "rehearsal", true)
        .await
        .map_err(|error| error.to_string())?;
    Ok(json!({"journalUs": rows_us, "overviewUs": started.elapsed().as_micros()}))
}

async fn seed(db: &LocalDb, table: &str, rows: &Json) -> Result<(), String> {
    let rows = rows
        .as_array()
        .ok_or_else(|| format!("rows.json has no `{table}` array"))?;
    let (parents, children): (Vec<_>, Vec<_>) = rows
        .iter()
        .partition(|row| row["parent_thread_id"].is_null());
    for row in parents.into_iter().chain(children) {
        let row = row.as_object().ok_or("a row is not an object")?;
        let columns: Vec<&str> = row.keys().map(String::as_str).collect();
        if !columns
            .iter()
            .all(|name| name.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'))
        {
            return Err(format!(
                "`{table}` has a column name this tool does not take"
            ));
        }
        let values: Vec<Value> = row
            .values()
            .map(|value| match value {
                Json::Null => Value::Null,
                Json::Number(number) => Value::Integer(number.as_i64().unwrap_or_default()),
                Json::String(text) => Value::Text(text.clone()),
                other => Value::Text(other.to_string()),
            })
            .collect();
        db.execute(
            format!(
                "INSERT OR IGNORE INTO {table}({}) VALUES ({})",
                columns.join(", "),
                vec!["?"; columns.len()].join(", ")
            ),
            values,
        )
        .await
        .map_err(|error| format!("{table}: {error}"))?;
    }
    Ok(())
}
