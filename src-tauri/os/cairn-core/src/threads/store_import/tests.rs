use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::LazyLock;

use cairn_core_base::storage::migrated_test_db;
use cairn_core_base::threads::store::stage_store_for_test;

use super::*;
use crate::threads::db_store::ThreadStore;

static CORRUPT: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Mutex::default);

pub(super) async fn corrupt(conn: &TrackedConnection, thread_id: &str) -> DbResult<()> {
    if CORRUPT.lock().unwrap().contains(thread_id) {
        conn.execute(
            "UPDATE thread_journal SET note = note || '!' WHERE thread_id = ?1 AND id = 1",
            params![thread_id],
        )
        .await?;
    }
    Ok(())
}

async fn database(name: &str, threads: &[&str]) -> Arc<LocalDb> {
    let db = Arc::new(migrated_test_db(name).await);
    db.execute_script(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
         VALUES ('p', 'default', 'P', 'p', '/tmp/p', 1, 1);",
    )
    .await
    .unwrap();
    for thread in threads {
        db.execute(
            "INSERT INTO threads(id, project_id, name, created_at, updated_at) VALUES (?1, 'p', ?1, 1, 1)",
            (*thread,),
        )
        .await
        .unwrap();
    }
    db
}

const OWN_SCHEMA: &str = "
    CREATE TABLE notes(id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT DEFAULT ('a ' || 'b'), parent INTEGER REFERENCES notes(id));
    CREATE TABLE marks(id INTEGER PRIMARY KEY, note INTEGER NOT NULL REFERENCES notes(id) ON DELETE CASCADE);
    CREATE TABLE odd(rowid TEXT, body VARCHAR(20) UNIQUE, raw);
    CREATE UNIQUE INDEX by_body ON notes(body) WHERE body IS NOT NULL;
    CREATE VIEW joined AS SELECT n.body, j.note FROM notes n JOIN journal j ON j.id = n.id;
    CREATE TRIGGER decorate AFTER INSERT ON notes BEGIN
      UPDATE notes SET body = NEW.body || '!' WHERE id = NEW.id;
    END;";

const OWN_ROWS: &str = "
    INSERT INTO notes(id, body, parent) VALUES (1, 'root', NULL), (2, NULL, 1), (50, 'gone', NULL);
    DELETE FROM notes WHERE id = 50;
    INSERT INTO marks VALUES (1, 1), (2, 2);
    INSERT INTO odd(_rowid_, rowid, body, raw) VALUES (11, 'same', 'x', X'00FF'), (29, 'same', 'y', 0.1), (30, NULL, 'z', 9e999);
    UPDATE intent SET current_intent = 'Ship it', updated_at = '2026-01-02T03:04:05Z' WHERE id = 1;
    INSERT INTO journal(id, ts, kind, note, refs) VALUES (1, '2026-01-01T00:00:00Z', 'watch', 'first', '[\"cairn://p/p/1\"]'), (7, '2026-01-02T00:00:00Z', 'decision', 'seventh', '[]');
    INSERT INTO _cairn_grant_writes(id, ts, grant_id, issue, node, table_name, action, changed)
      VALUES (3, '2026-01-01T00:00:00.000Z', 'g', 'cairn://p/p/1', 'cairn://p/p/1/1/b', 'notes', 'insert', 1);";

async fn stage(dir: &Path, thread: &str) -> PathBuf {
    let path = dir.join(format!("{thread}.db"));
    let file = stage_store_for_test(&path, "0008").await;
    file.execute_batch(OWN_SCHEMA).await.unwrap();
    file.execute_script(OWN_ROWS).await.unwrap();
    for n in 1..=12 {
        file.execute(
            "INSERT INTO headlines(ts, line, ref, until) VALUES ('2026-01-01T00:00:00Z', ?1, 'cairn://p/p/1', '2026-01-01T00:00:00Z')",
            (format!("line {n}"),),
        )
        .await
        .unwrap();
    }
    file.execute("UPDATE headlines SET until = '2099-01-01T00:00:00Z'", ())
        .await
        .unwrap();
    path
}

async fn run(db: &LocalDb, dir: &Path) -> StoreImportReport {
    import_stores(db, dir, |_, _| {}).await.unwrap()
}

async fn count(db: &LocalDb, sql: &str) -> i64 {
    db.query_opt_i64(sql, ()).await.unwrap().unwrap()
}

#[tokio::test]
async fn every_store_moves_whole_once_and_an_interrupted_rename_finishes_at_the_next_boot() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(
        "store-import-whole.db",
        &["si-full", "si-own", "si-rulings", "si-blank"],
    )
    .await;
    db.execute(
        "UPDATE threads SET parent_thread_id = 'si-full' WHERE id = 'si-own'",
        (),
    )
    .await
    .unwrap();
    let full = stage(dir.path(), "si-full").await;
    let own = stage_store_for_test(&dir.path().join("si-own.db"), "0004").await;
    own.execute_batch("CREATE TABLE journal(id INTEGER PRIMARY KEY, entry TEXT)")
        .await
        .unwrap();
    own.execute("INSERT INTO journal(entry) VALUES ('mine')", ())
        .await
        .unwrap();
    drop(own);
    let rulings = dir.path().join("si-rulings.db");
    let held_file = stage_store_for_test(&rulings, "0001").await;
    held_file
        .execute_script(
            "INSERT INTO _cairn_rulings(slug,text,status,rationale,provenance)
             VALUES ('kept','A ruling','accepted','Because','[\"cairn://p/p/1\"]')",
        )
        .await
        .unwrap();
    drop(held_file);
    drop(stage_store_for_test(&dir.path().join("si-stray.db"), "0008").await);

    let report = run(&db, dir.path()).await;
    assert_eq!(report.unowned, ["si-stray"]);
    assert_eq!(report.blank, ["si-blank"]);
    assert_eq!(
        report.held.keys().collect::<Vec<_>>(),
        ["si-rulings"],
        "{:?}",
        report.held
    );
    assert_eq!(report.imported.len(), 2);
    assert!(rulings.is_file());
    assert!(dir.path().join("si-stray.db").is_file());
    let Err(refused) = ThreadStore::open(&db, "si-rulings").await else {
        panic!("a held record must not read as an empty one");
    };
    assert!(
        refused.contains("has not been moved") && refused.contains("1 rulings"),
        "{refused}"
    );

    let store = ThreadStore::open(&db, "si-full").await.unwrap();
    let text = |sql: &'static str| {
        let store = store.clone();
        async move { store.query_opt_text(sql, ()).await.unwrap() }
    };
    let number = |sql: &'static str| {
        let store = store.clone();
        async move { store.query_opt_i64(sql, ()).await.unwrap() }
    };
    assert_eq!(
        text("SELECT current_intent || updated_at FROM intent").await,
        Some("Ship it2026-01-02T03:04:05Z".into())
    );
    assert_eq!(
        text("SELECT group_concat(id || ts || note, ',') FROM journal").await,
        Some("12026-01-01T00:00:00Zfirst,72026-01-02T00:00:00Zseventh".into())
    );
    assert_eq!(
        number("SELECT count(*) FROM headlines WHERE until = '2099-01-01T00:00:00Z'").await,
        Some(12),
        "a store may hold more live lines than an insert allows"
    );
    assert_eq!(
        count(
            &db,
            "SELECT (SELECT count(text_written_at) FROM thread_intent)
                  + (SELECT count(text_written_at) FROM thread_journal)
                  + (SELECT count(text_written_at) FROM thread_headlines)"
        )
        .await,
        0,
        "an import knows no time its text was written"
    );
    assert_eq!(
        number("SELECT max(id) FROM _cairn_grant_writes").await,
        Some(3)
    );
    assert_eq!(text("SELECT body FROM joined").await, Some("root!".into()));
    let odd = store
        .query_all(
            "SELECT _rowid_, rowid, raw FROM odd ORDER BY _rowid_",
            (),
            |row| Ok((row.i64(0)?, row.opt_text(1)?, row.get_value(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        odd,
        [
            (11, Some("same".into()), Value::Blob(vec![0, 255])),
            (29, Some("same".into()), Value::Real(0.1)),
            (30, None, Value::Real(f64::INFINITY)),
        ]
    );
    store
        .execute("INSERT INTO notes(body) VALUES ('new')", ())
        .await
        .unwrap();
    assert_eq!(
        text("SELECT id || body FROM notes ORDER BY id DESC LIMIT 1").await,
        Some("51new!".into()),
        "the watermark and the trigger travel, and loading fired nothing"
    );
    store
        .execute(
            "INSERT INTO journal(kind, note) VALUES ('event', 'next')",
            (),
        )
        .await
        .unwrap();
    assert_eq!(number("SELECT max(id) FROM journal").await, Some(8));
    let moved = ThreadStore::open(&db, "si-own").await.unwrap();
    assert_eq!(
        moved
            .query_opt_text("SELECT entry FROM journal_own", ())
            .await
            .unwrap()
            .as_deref(),
        Some("mine")
    );

    let receipt = db
        .query_one(
            "SELECT tables_json, rows FROM thread_store_imports WHERE thread_id = 'si-full'",
            (),
            |row| Ok((row.text(0)?, row.i64(1)?)),
        )
        .await
        .unwrap();
    let tables: serde_json::Value = serde_json::from_str(&receipt.0).unwrap();
    assert_eq!(tables["notes"]["rows"], 2);
    assert_eq!(receipt.1, 1 + 2 + 12 + 1 + 2 + 2 + 3);

    let aside = store::imported_path(&full);
    assert!(!full.exists() && aside.is_file());
    let [main, .., log, _] = store::sidecar_paths(&full);
    let [aside_main, .., aside_log, _] = store::sidecar_paths(&aside);
    assert!(aside_log.is_file(), "the rows live in the log");
    for undone in [
        vec![(&aside_main, &main)],
        vec![(&aside_main, &main), (&aside_log, &log)],
    ] {
        for (from, to) in undone {
            std::fs::rename(from, to).unwrap();
        }
        let before = count(&db, "SELECT COUNT(*) FROM thread_journal").await;
        let again = run(&db, dir.path()).await;
        assert!(again.imported.is_empty() && again.blank.is_empty());
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM thread_journal").await,
            before
        );
        assert!(!main.exists() && !log.exists());
        assert!(aside_main.is_file() && aside_log.is_file());
    }
}

#[tokio::test]
async fn a_copy_that_does_not_match_its_file_leaves_nothing_behind_and_is_retried() {
    let dir = tempfile::tempdir().unwrap();
    let db = database("store-import-corrupt.db", &["si-corrupt", "si-foreign"]).await;
    let path = stage(dir.path(), "si-corrupt").await;
    let foreign = stage_store_for_test(&dir.path().join("si-foreign.db"), "0008").await;
    foreign
        .execute_batch(
            "CREATE TABLE linked(id INTEGER PRIMARY KEY, entry INTEGER REFERENCES journal(id))",
        )
        .await
        .unwrap();
    drop(foreign);
    CORRUPT.lock().unwrap().insert("si-corrupt".into());

    let report = run(&db, dir.path()).await;
    assert!(report.imported.is_empty());
    assert!(
        report.held["si-corrupt"].contains("the copy of `journal` does not match its file"),
        "{:?}",
        report.held
    );
    assert!(
        report.held["si-foreign"].contains("cannot reference a starter record"),
        "{:?}",
        report.held
    );
    assert!(path.is_file());
    for table in [
        "thread_intent",
        "thread_journal",
        "thread_headlines",
        "thread_objects",
        "thread_store_imports",
        "sqlite_schema WHERE name GLOB 'thread_obj_[0-9]*'",
    ] {
        let sql = format!("SELECT COUNT(*) FROM {table}");
        assert_eq!(count(&db, &sql).await, 0, "{table}");
    }

    CORRUPT.lock().unwrap().remove("si-corrupt");
    let report = run(&db, dir.path()).await;
    assert_eq!(report.imported.len(), 1);
    ThreadStore::open(&db, "si-corrupt").await.unwrap();
}
