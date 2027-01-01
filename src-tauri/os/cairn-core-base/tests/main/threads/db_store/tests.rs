use cairn_core_base::resource_support::sql_policy;
use cairn_core_base::storage::{DbResult, RowExt};
use cairn_core_base::threads::db_store::*;
use std::sync::Arc;

#[test]
fn write_policy_confines_the_database_file() {
    for sql in ["ATTACH 'other.db' AS other", "DETACH other"] {
        assert!(validate_write_sql(sql)
            .unwrap_err()
            .contains("holds only its own tables"));
    }
    for sql in ["ANALYZE", "REINDEX notes"] {
        assert!(validate_write_sql(sql)
            .unwrap_err()
            .contains("every other thread's"));
    }
    assert!(validate_write_sql("VACUUM INTO '/tmp/export.db'")
        .unwrap_err()
        .contains("arbitrary path"));
    assert!(validate_write_sql("PRAGMA journal_mode=delete")
        .unwrap_err()
        .contains("schema PRAGMAs"));
}

#[test]
fn write_policy_protects_app_contract_ddl_in_every_identifier_form() {
    for sql in [
        "DROP TABLE _cairn_open_questions",
        "DROP TABLE \"_cairn_open_questions\"",
        "ALTER TABLE `_cairn_open_questions` ADD COLUMN extra TEXT",
        "CREATE INDEX [_cairn_private] ON x(id)",
    ] {
        validate_write_sql(sql).unwrap_err();
    }

    for sql in [
        "INSERT INTO _cairn_open_questions(question) VALUES ('x')",
        "UPDATE \"_cairn_open_questions\" SET question = 'x'",
        "DELETE FROM [_cairn_open_questions]",
    ] {
        assert!(validate_write_sql(sql).is_ok(), "{sql}");
    }
}

#[test]
fn write_policy_protects_the_starter_record_and_the_ledger_by_name() {
    for sql in [
        "DROP TABLE journal",
        "DROP TABLE IF EXISTS \"intent\"",
        "ALTER TABLE journal ADD COLUMN extra TEXT",
        "ALTER TABLE notes RENAME TO journal",
        "CREATE TABLE IF NOT EXISTS Intent(id INTEGER)",
        "CREATE VIEW journal AS SELECT 1",
        "CREATE INDEX mine ON journal(note)",
        "CREATE TRIGGER mine AFTER INSERT ON main.intent BEGIN SELECT 1; END",
        "DROP TABLE cairn_schema_migrations",
        "DROP TRIGGER _cairn_journal_resolve",
    ] {
        validate_write_statement_for_test(sql).unwrap_err();
    }
    for sql in [
            "INSERT INTO journal(kind, note) VALUES ('event', 'x')",
            "UPDATE intent SET working = 'x' WHERE id = 1",
            "CREATE TABLE tasks(id INTEGER PRIMARY KEY, intent TEXT, journal TEXT)",
            "CREATE TABLE journal_notes(id INTEGER)",
            "CREATE TABLE digest AS SELECT note FROM journal",
            "CREATE TRIGGER mine AFTER INSERT ON notes BEGIN INSERT INTO journal(kind, note) VALUES ('event', NEW.body); END",
            "ALTER TABLE notes RENAME COLUMN body TO note",
        ] {
            assert!(validate_write_statement_for_test(sql).is_ok(), "{sql}");
        }
}

#[test]
fn write_policy_points_retired_ruling_sql_at_tenets() {
    for sql in [
        "INSERT INTO _cairn_rulings(slug) VALUES ('x')",
        "UPDATE \"_cairn_rulings\" SET slug = 'x'",
        "DELETE FROM [_CAIRN_RULINGS]",
        "DROP TABLE _cairn_rulings",
    ] {
        let error = validate_write_sql(sql).unwrap_err();
        assert!(
            error.contains(sql_policy::RULINGS_ARE_TENETS),
            "{sql}: {error}"
        );
    }
    assert!(validate_write_sql("INSERT INTO notes(body) VALUES ('_cairn_rulings')").is_ok());
}

#[tokio::test]
async fn concurrent_writers_take_distinct_ids_and_share_one_headline_cap() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("concurrent-writers.db").await);
    let store = cairn_core_base::threads::testing::seed_record(&db, "owner").await;
    let emitter = cairn_core_base::services::testing::CapturingEmitter::default();
    let write = |table: &'static str, granted: bool| {
        let (db, emitter) = (db.clone(), &emitter);
        async move {
            let columns = match table {
                "journal" => "(kind, note) VALUES ('event', 'x')",
                _ => "(line, ref) VALUES ('x', 'cairn://p/p/1')",
            };
            let scope = WriteScope {
                thread_id: "owner".into(),
                project_id: "record-project".into(),
                project: "records".into(),
                home: cairn_uri::ThreadHome::top("owner"),
                attribution: granted.then(|| GrantAttribution {
                    grant_id: "g".into(),
                    issue: "i".into(),
                    node: "n".into(),
                    run_id: None,
                }),
            };
            apply_write(
                &scope,
                vec![WriteStatement {
                    sql: format!("INSERT INTO {table} {columns} RETURNING id"),
                    params: vec![],
                    row: Some(RowTarget {
                        table: table.into(),
                        action: RowAction::Insert,
                        key: RowKey::Returned,
                        position: None,
                    }),
                }],
                emitter,
                &db,
            )
            .await
        }
    };
    let journal =
        futures_util::future::join_all((0..8).map(|n| write("journal", n % 2 == 0))).await;
    for outcome in journal {
        outcome.unwrap();
    }
    let headlines =
        futures_util::future::join_all((0..12).map(|_| write("headlines", false))).await;
    assert_eq!(
        headlines.iter().filter(|outcome| outcome.is_ok()).count(),
        10
    );
    for (sql, expected) in [
        ("SELECT count(DISTINCT id) FROM journal WHERE id <= 8", 8),
        (
            "SELECT count(DISTINCT id) FROM _cairn_grant_writes WHERE id <= 4",
            4,
        ),
        ("SELECT count(*) FROM headlines", 10),
    ] {
        assert_eq!(
            store.query_opt_i64(sql, ()).await.unwrap(),
            Some(expected),
            "{sql}"
        );
    }
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(DISTINCT source_id) FROM search_outbox WHERE content_type = 'thread_row'",
            (),
        )
        .await
        .unwrap(),
        Some(18)
    );
}

#[tokio::test]
async fn only_a_change_to_the_quoted_text_dates_it_and_the_date_stays_hidden() {
    const OLD: &str = "2020-01-01T00:00:00Z";
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("text-written.db").await);
    let store = cairn_core_base::threads::testing::seed_record(&db, "owner").await;
    store
        .execute_script(
            "INSERT INTO journal(kind, note) VALUES ('watch', 'first');
                 INSERT INTO headlines(line, ref) VALUES ('first', 'https://example.org');",
        )
        .await
        .unwrap();
    let stamps = |table: &'static str| {
        let db = db.clone();
        async move {
            db.query_one(
                format!("SELECT text_written_at FROM {table} WHERE thread_id = 'owner' AND id = 1"),
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap()
        }
    };
    for (table, sql, dates_text) in [
        (
            "thread_intent",
            "UPDATE intent SET working = 'busy' WHERE id = 1",
            false,
        ),
        (
            "thread_intent",
            "UPDATE intent SET current_intent = current_intent WHERE id = 1",
            false,
        ),
        (
            "thread_intent",
            "UPDATE intent SET current_intent = 'Go' WHERE id = 1",
            true,
        ),
        (
            "thread_journal",
            "UPDATE journal SET note = 'first', refs = '[\"x\"]' WHERE id = 1",
            false,
        ),
        (
            "thread_journal",
            "UPDATE journal SET resolution = 'done' WHERE id = 1",
            false,
        ),
        (
            "thread_journal",
            "UPDATE journal SET note = 'second' WHERE id = 1",
            true,
        ),
        (
            "thread_journal",
            "UPDATE journal SET kind = 'queue' WHERE id = 1",
            true,
        ),
        (
            "thread_journal",
            "INSERT INTO journal(id, kind, note) VALUES (1, 'queue', 'third')
                 ON CONFLICT(id) DO UPDATE SET note = excluded.note",
            true,
        ),
        (
            "thread_headlines",
            "UPDATE headlines SET until = '2099-01-01T00:00:00Z' WHERE id = 1",
            false,
        ),
        (
            "thread_headlines",
            "UPDATE headlines SET line = 'second' WHERE id = 1",
            true,
        ),
    ] {
        db.execute(
            format!("UPDATE {table} SET text_written_at = '{OLD}' WHERE thread_id = 'owner'"),
            (),
        )
        .await
        .unwrap();
        assert_eq!(store.execute(sql, ()).await.unwrap(), 1, "{sql}");
        assert_eq!(
            stamps(table).await.as_deref() != Some(OLD),
            dates_text,
            "{sql}"
        );
    }

    store
            .execute(
                "UPDATE intent SET current_intent = 'Stay', updated_at = '2021-01-01T00:00:00Z' WHERE id = 1",
                (),
            )
            .await
            .unwrap();
    assert_eq!(
        store
            .query_opt_text("SELECT updated_at FROM intent", ())
            .await
            .unwrap()
            .as_deref(),
        Some("2021-01-01T00:00:00Z"),
        "dating the text keeps a row time the writer set"
    );
    store
        .execute("UPDATE intent SET working = 'later' WHERE id = 1", ())
        .await
        .unwrap();
    assert_ne!(
        store
            .query_opt_text("SELECT updated_at FROM intent", ())
            .await
            .unwrap()
            .as_deref(),
        Some("2021-01-01T00:00:00Z")
    );
    for (table, columns) in [("intent", 4), ("journal", 7), ("headlines", 5)] {
        let width = store
            .query_all(format!("SELECT * FROM {table}"), (), |row| {
                Ok(row.column_count())
            })
            .await
            .unwrap();
        assert_eq!(width, [columns], "{table}");
        let shape = cairn_core_base::resource_support::sql_rows::load_shape(&store, table)
            .await
            .unwrap()
            .unwrap();
        assert!(shape.column("text_written_at").is_none(), "{table}");
    }
}

#[tokio::test]
async fn explain_and_schema_references_name_only_the_threads_own_objects() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("explain-thread.db").await);
    let store = cairn_core_base::threads::testing::seed_record(&db, "owner").await;
    store
        .execute_script(
            "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT UNIQUE);
                 CREATE TABLE marks(id INTEGER PRIMARY KEY, note INTEGER REFERENCES notes(id));",
        )
        .await
        .unwrap();
    for sql in [
            "EXPLAIN QUERY PLAN SELECT * FROM notes JOIN journal ON journal.id = notes.id WHERE body = 'x'",
            "EXPLAIN SELECT note FROM journal",
        ] {
            let plan = store
                .query_all(sql, (), |row| {
                    (0..row.column_count())
                        .map(|index| Ok(format!("{:?}", row.get_value(index)?)))
                        .collect::<DbResult<Vec<_>>>()
                })
                .await
                .unwrap()
                .concat()
                .join(" ");
            assert!(!plan.is_empty(), "{sql}");
            assert!(
                !plan.contains("thread_obj") && !plan.contains("thread_journal"),
                "{plan}"
            );
        }
    let tables = cairn_core_base::resource_support::sql_schema::schema_projection(&store)
        .await
        .unwrap();
    let marks = tables.iter().find(|table| table.name == "marks").unwrap();
    assert_eq!(marks.references[0].outgoing(), "(note) -> notes(id)");
    assert!(tables
        .iter()
        .all(|table| table.references.iter().all(|key| key.to_table != "threads")));
}
