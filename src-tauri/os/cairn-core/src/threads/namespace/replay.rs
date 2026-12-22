use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use cairn_core_base::projects::export::export_project;
use cairn_core_base::projects::thread_objects::decode_cell;
use cairn_core_base::storage::{migrated_test_db, RowExt};
use cairn_db::storage::history_pack::encode::stored_value;
use serde_json::{json, Value as Json};

use super::*;

use super::restore::{restore_objects, ObjectSource, TableRows};
use super::testing::ThreadSql;

const STATIC_TABLES: [&str; 4] = ["projects", "threads", "thread_intent", "thread_journal"];

type StaticRows = Vec<(String, Vec<String>, Vec<Vec<Value>>)>;

fn bad(what: impl std::fmt::Display) -> DbError {
    DbError::internal(format!("invalid export: {what}"))
}

fn jsonl(path: &Path) -> DbResult<Vec<Json>> {
    std::fs::read_to_string(path)
        .map_err(|error| bad(format!("{}: {error}", path.display())))?
        .lines()
        .map(|line| serde_json::from_str(line).map_err(bad))
        .collect()
}

fn text(value: &Json, key: &str) -> DbResult<String> {
    value[key]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| bad(format!("{key} is not text")))
}

fn strings(value: &Json) -> DbResult<Vec<String>> {
    value
        .as_array()
        .ok_or_else(|| bad("columns"))?
        .iter()
        .map(|item| {
            item.as_str()
                .map(str::to_owned)
                .ok_or_else(|| bad("columns"))
        })
        .collect()
}

fn read_rows(dir: &Path, entry: &Json, n: i64) -> DbResult<TableRows> {
    let file = format!("thread_objects/{n}.jsonl");
    if entry["file"] != json!(file) {
        return Err(bad(format!("object {n} names a foreign row file")));
    }
    let columns = strings(&entry["columns"])?;
    let rows = jsonl(&dir.join(file))?
        .iter()
        .map(|row| {
            let values = row["values"]
                .as_array()
                .filter(|values| values.len() == columns.len())
                .ok_or_else(|| bad("row width"))?
                .iter()
                .map(|cell| decode_cell(cell).ok_or_else(|| bad("cell")))
                .collect::<DbResult<_>>()?;
            Ok((row["rowid"].as_i64().ok_or_else(|| bad("rowid"))?, values))
        })
        .collect::<DbResult<_>>()?;
    Ok(TableRows {
        columns,
        rows,
        sequence: entry["sequence"].as_i64(),
    })
}

fn load(dir: &Path) -> DbResult<(StaticRows, Vec<ObjectSource>)> {
    let manifest: Json = serde_json::from_slice(
        &std::fs::read(dir.join("manifest.json")).map_err(|error| bad(error.to_string()))?,
    )
    .map_err(bad)?;
    if manifest["format_version"] != 3 {
        return Err(bad("format version"));
    }
    let tables = manifest["tables"].as_array().ok_or_else(|| bad("tables"))?;
    let mut statics = Vec::new();
    for name in STATIC_TABLES {
        let columns = tables
            .iter()
            .find(|table| table["table"] == name)
            .and_then(|table| table["columns"].as_array())
            .ok_or_else(|| bad(name))?;
        let rows = jsonl(&dir.join(format!("tables/{name}.jsonl")))?
            .iter()
            .map(|row| {
                columns
                    .iter()
                    .map(|column| {
                        let key = text(column, "name")?;
                        Ok(stored_value(&row[&key], &text(column, "declared_type")?))
                    })
                    .collect::<DbResult<Vec<_>>>()
            })
            .collect::<DbResult<Vec<_>>>()?;
        let columns = columns
            .iter()
            .map(|column| text(column, "name"))
            .collect::<DbResult<_>>()?;
        statics.push((name.to_owned(), columns, rows));
    }

    let threads: HashSet<String> = jsonl(&dir.join("tables/threads.jsonl"))?
        .iter()
        .map(|thread| text(thread, "id"))
        .collect::<DbResult<_>>()?;
    let registry = jsonl(&dir.join("tables/thread_objects.jsonl"))?;
    let entries = manifest["thread_objects"]
        .as_array()
        .ok_or_else(|| bad("thread_objects"))?;
    let mut by_thread: BTreeMap<String, Vec<Object>> = BTreeMap::new();
    let mut numbers = HashSet::new();
    for entry in entries {
        let object = Object {
            n: entry["n"].as_i64().ok_or_else(|| bad("n"))?,
            name: text(entry, "name")?,
            kind: ObjectKind::from_schema(&text(entry, "kind")?)?,
            of_table: entry["of_table"].as_i64(),
        };
        let thread = text(entry, "thread_id")?;
        let registered = registry.iter().any(|row| {
            ["n", "thread_id", "kind", "name", "of_table"]
                .iter()
                .all(|key| row[key] == entry[key])
        });
        if !threads.contains(&thread) || !registered || !numbers.insert(object.n) {
            return Err(bad(format!(
                "object {} does not match its registry",
                object.n
            )));
        }
        by_thread.entry(thread).or_default().push(object);
    }
    if registry.len() != entries.len() {
        return Err(bad("registry rows without an object"));
    }

    let mut sources = Vec::new();
    for entry in entries {
        let thread = text(entry, "thread_id")?;
        let objects = &by_thread[&thread];
        let object = objects
            .iter()
            .find(|object| Some(object.n) == entry["n"].as_i64())
            .ok_or_else(|| bad("n"))?;
        let attached = match object.kind {
            ObjectKind::Index | ObjectKind::Trigger => objects
                .iter()
                .find(|owner| Some(owner.n) == object.of_table && owner.n < object.n)
                .ok_or_else(|| bad("attachment"))?,
            _ if object.of_table.is_some() => return Err(bad("attachment")),
            _ => object,
        };
        let command = catalog::parse_one(&text(entry, "sql")?)?;
        let command = resolve::ddl::logical_schema(object, command, objects, &thread)?;
        catalog::check_rendered_header(&command, object, attached)?;
        let Cmd::Stmt(logical) = command else {
            return Err(bad("schema"));
        };
        let rows = match object.kind {
            ObjectKind::Table => Some(read_rows(dir, entry, object.n)?),
            _ if entry.get("file").is_some() => return Err(bad("rows of a non-table")),
            _ => None,
        };
        sources.push(ObjectSource {
            object: object.clone(),
            thread,
            logical,
            rows,
        });
    }
    Ok((statics, sources))
}

async fn restore(
    conn: &TrackedConnection,
    statics: StaticRows,
    sources: Vec<ObjectSource>,
) -> DbResult<BTreeMap<i64, i64>> {
    conn.execute("PRAGMA defer_foreign_keys = ON", ()).await?;
    for (table, columns, rows) in statics {
        let sql = format!(
            "INSERT INTO {table}({}) VALUES ({})",
            columns.join(", "),
            vec!["?"; columns.len()].join(", ")
        );
        for values in rows {
            conn.execute(&sql, values).await?;
        }
    }
    Ok(restore_objects(conn, &sources)
        .await?
        .into_iter()
        .map(|(source, object)| (source, object.n))
        .collect())
}

async fn replay(dir: &Path, db: &LocalDb) -> DbResult<BTreeMap<i64, i64>> {
    let (statics, sources) = load(dir)?;
    let statements = NonZeroUsize::new(sources.len()).ok_or_else(|| bad("no objects"))?;
    db.schema_change(
        statements,
        move |conn| Box::pin(restore(conn, statics.clone(), sources.clone())),
        SCHEMA_BUDGET,
    )
    .await
}

async fn add_project(db: &LocalDb, id: &str, thread: &str) {
    db.execute_script(format!(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('{id}', 'default', '{id}', '{id}', '/tmp/{id}', 1, 1);
         INSERT INTO threads(id, project_id, name, created_at, updated_at)
           VALUES ('{thread}', '{id}', 'probe', 1, 1);"
    ))
    .await
    .unwrap();
}

async fn run(sql: &ThreadSql<'_>, owner: &str, statements: &str) {
    let count = {
        let mut parser = Parser::new(statements.as_bytes());
        let mut count = 0;
        while parser.next_cmd().unwrap().is_some() {
            count += 1;
        }
        count
    };
    sql.writer(owner)
        .execute(statements, vec![vec![]; count])
        .await
        .unwrap_or_else(|error| panic!("{error}: {statements}"));
}

const THREAD_SCHEMA: &str = "
    CREATE TABLE notes(id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT, parent INTEGER REFERENCES notes(id));
    CREATE TABLE marks(id INTEGER PRIMARY KEY, note INTEGER NOT NULL REFERENCES notes(id));
    ALTER TABLE notes ADD COLUMN mark INTEGER REFERENCES marks(id);
    CREATE TABLE odd(rowid TEXT, body TEXT, raw, doubled AS (length(body) * 2));
    INSERT INTO notes(id, body) VALUES (1, 'root'), (2, NULL), (50, 'gone');
    INSERT INTO marks VALUES (1, 1), (2, 2);
    UPDATE notes SET mark = id, parent = 1 WHERE id < 3;
    DELETE FROM notes WHERE id = 50;
    INSERT INTO odd(_rowid_, rowid, body, raw) VALUES (11, 'same', X'00FF', 0.1), (29, 'same', 0.1, 9e999), (30, 'same', '7', '7');
    INSERT INTO journal(kind, note) VALUES ('watch', 'journalled');
    CREATE UNIQUE INDEX by_body ON notes(body);
    CREATE VIEW joined AS SELECT n.body, j.note FROM notes n JOIN journal j ON j.id = n.id;
    CREATE VIEW outer_view AS SELECT body FROM joined;
    CREATE TRIGGER decorate AFTER INSERT ON notes BEGIN
      UPDATE notes SET body = NEW.body || '!' WHERE id = NEW.id;
      UPDATE journal SET note = 'touched' WHERE id = 1;
    END;
    ALTER TABLE marks RENAME TO labels;";

async fn exported(name: &str) -> (tempfile::TempDir, std::path::PathBuf) {
    let db = Arc::new(migrated_test_db(&format!("{name}-source.db")).await);
    add_project(&db, "alpha", "a").await;
    add_project(&db, "beta", "b").await;
    {
        let sql = ThreadSql::new(&db);
        run(&sql, "b", "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT); INSERT INTO notes VALUES (1, 'foreign');").await;
        run(&sql, "a", THREAD_SCHEMA).await;
    }
    let out = tempfile::tempdir().unwrap();
    let dir = out.path().join("export");
    export_project(db, "alpha".into(), dir.clone())
        .await
        .unwrap();
    (out, dir)
}

async fn occupied_destination(name: &str) -> LocalDb {
    let db = migrated_test_db(&format!("{name}-destination.db")).await;
    add_project(&db, "gamma", "c").await;
    let sql = ThreadSql::new(&db);
    for table in 1..=12 {
        run(&sql, "c", &format!("CREATE TABLE mine{table}(id INTEGER PRIMARY KEY, body TEXT); INSERT INTO mine{table} VALUES ({table}, 'kept')")).await;
    }
    db
}

async fn read(sql: &ThreadSql<'_>, owner: &str, query: &str) -> Vec<Vec<Value>> {
    sql.read(owner, query, vec![])
        .await
        .unwrap_or_else(|error| panic!("{error}: {query}"))
        .rows
}

fn t(value: &str) -> Value {
    Value::Text(value.into())
}

#[tokio::test]
async fn an_export_replays_beside_colliding_objects_under_fresh_numbers() {
    let (_out, dir) = exported("round-trip").await;
    let db = occupied_destination("round-trip").await;
    let numbers = replay(&dir, &db).await.unwrap();
    assert_eq!(numbers.len(), 7);
    assert!(numbers.keys().all(|source| *source <= 12));
    assert!(numbers.values().all(|fresh| *fresh > 12));

    let sql = ThreadSql::new(&db);
    let i = Value::Integer;
    assert_eq!(
        read(
            &sql,
            "a",
            "SELECT id, body, parent, mark FROM notes ORDER BY id"
        )
        .await,
        [
            vec![i(1), t("root"), i(1), i(1)],
            vec![i(2), Value::Null, i(1), i(2)],
        ]
    );
    assert_eq!(
        read(&sql, "a", "SELECT id, note FROM labels ORDER BY id").await,
        [vec![i(1), i(1)], vec![i(2), i(2)]]
    );
    assert_eq!(
        read(
            &sql,
            "a",
            "SELECT _rowid_, rowid, body, raw, doubled FROM odd ORDER BY _rowid_"
        )
        .await,
        [
            vec![
                i(11),
                t("same"),
                Value::Blob(vec![0, 255]),
                Value::Real(0.1),
                i(4)
            ],
            vec![i(29), t("same"), t("0.1"), Value::Real(f64::INFINITY), i(6)],
            vec![i(30), t("same"), t("7"), t("7"), i(2)],
        ]
    );
    assert_eq!(
        read(&sql, "a", "SELECT body FROM outer_view").await,
        [vec![t("root")]]
    );
    assert_eq!(
        read(&sql, "a", "SELECT note FROM journal").await,
        [vec![t("journalled")]],
        "loading rows must not fire the trigger"
    );
    for table in 1..=12 {
        assert_eq!(
            read(&sql, "c", &format!("SELECT id, body FROM mine{table}")).await,
            [vec![i(table), t("kept")]]
        );
    }

    let writer = sql.writer("a");
    for refused in [
        "INSERT INTO notes(body) VALUES ('root')",
        "INSERT INTO labels VALUES (9, 999)",
    ] {
        assert!(
            writer.execute(refused, vec![vec![]]).await.is_err(),
            "{refused}"
        );
    }
    run(&sql, "a", "INSERT INTO notes(body) VALUES ('new')").await;
    let newest = read(
        &sql,
        "a",
        "SELECT id, body FROM notes ORDER BY id DESC LIMIT 1",
    )
    .await;
    let Value::Integer(id) = newest[0][0] else {
        panic!("{newest:?}");
    };
    assert!(id > 50, "the watermark must travel: {id}");
    assert_eq!(newest[0][1], t("new!"));
    assert_eq!(
        read(&sql, "a", "SELECT note FROM journal").await,
        [vec![t("touched")]]
    );
}

async fn footprint(db: &LocalDb) -> (Vec<String>, i64) {
    let schema = db
        .query_all("SELECT name FROM sqlite_schema ORDER BY name", (), |row| {
            row.text(0)
        })
        .await
        .unwrap();
    let owners = db
        .query_one(
            "SELECT (SELECT count(*) FROM thread_objects) + (SELECT count(*) FROM threads)
                  + (SELECT count(*) FROM projects)",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    (schema, owners)
}

#[tokio::test]
async fn a_tampered_export_is_refused_and_leaves_the_destination_unchanged() {
    let (_out, dir) = exported("tampered").await;
    let db = occupied_destination("tampered").await;
    let before = footprint(&db).await;
    let manifest = dir.join("manifest.json");
    let original: Json = serde_json::from_slice(&std::fs::read(&manifest).unwrap()).unwrap();
    let position = |name: &str| {
        original["thread_objects"]
            .as_array()
            .unwrap()
            .iter()
            .position(|object| object["name"] == name)
            .unwrap()
    };
    let (view, notes, index) = (position("joined"), position("notes"), position("by_body"));
    let view_name = format!("thread_obj_{}", original["thread_objects"][view]["n"]);
    let table_name = format!("thread_obj_{}", original["thread_objects"][notes]["n"]);
    for (label, at, key, value) in [
        ("malformed", view, "sql", json!("CREATE VIEW")),
        (
            "two statements",
            view,
            "sql",
            json!(format!("CREATE VIEW {view_name} AS SELECT 1; DROP TABLE issues")),
        ),
        (
            "app table",
            view,
            "sql",
            json!(format!("CREATE VIEW {view_name} AS SELECT title FROM issues")),
        ),
        (
            "another thread's object",
            view,
            "sql",
            json!(format!("CREATE VIEW {view_name} AS SELECT * FROM thread_obj_1")),
        ),
        (
            "temporary",
            notes,
            "sql",
            json!(format!("CREATE TEMP TABLE {table_name}(id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT, parent INTEGER, mark INTEGER)")),
        ),
        ("wrong owner", notes, "thread_id", json!("c")),
        ("wrong kind", view, "kind", json!("table")),
        ("wrong attachment", index, "of_table", json!(1)),
        ("foreign file", notes, "file", json!("tables/projects.jsonl")),
        ("wrong columns", notes, "columns", json!(["id", "body", "parent", "other"])),
    ] {
        let mut tampered = original.clone();
        tampered["thread_objects"][at][key] = value;
        std::fs::write(&manifest, tampered.to_string()).unwrap();
        assert!(replay(&dir, &db).await.is_err(), "{label}");
        assert_eq!(footprint(&db).await, before, "{label}");
    }
    std::fs::write(&manifest, original.to_string()).unwrap();
    replay(&dir, &db).await.unwrap();
}
