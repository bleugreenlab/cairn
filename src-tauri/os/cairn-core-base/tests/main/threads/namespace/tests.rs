use cairn_core_base::storage::LocalDb;
use cairn_core_base::storage::{migrated_test_db, RowExt};
use cairn_core_base::threads::namespace::{
    hidden_column, testing::ThreadSql, Starter, StatementResult,
};
use cairn_db::turso::Value;

struct PageCall<'a> {
    sql: &'a ThreadSql<'a>,
    owner: &'a str,
}

impl PageCall<'_> {
    async fn read(&self, sql: &str) -> Result<StatementResult, String> {
        self.sql.read(self.owner, sql, vec![]).await
    }

    async fn write(&self, sql: &str) -> Result<Vec<StatementResult>, String> {
        self.sql.writer(self.owner).execute(sql, vec![vec![]]).await
    }
}

#[tokio::test]
async fn thread_sql_and_page_calls_are_confined_but_app_joins_cross_threads() {
    let db = migrated_test_db("confined-thread-records.db").await;
    db.execute_script(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
            VALUES ('p','default','P','alpha','/tmp/alpha',1,1),
                   ('q','default','Q','beta','/tmp/beta',1,1);
         INSERT INTO threads(id,project_id,name,created_at,updated_at)
            VALUES ('a','p','probe',1,1),('b','q','probe',1,1);
         INSERT INTO issues(id,project_id,number,title,created_at,updated_at,parent_thread_id)
            VALUES ('ia','p',1,'Issue A',1,1,'a'),('ib','q',1,'Issue B',1,1,'b');",
    )
    .await
    .unwrap();
    let sql = ThreadSql::new(&db);
    for (owner, note) in [("a", "A"), ("b", "B")] {
        let results = sql
            .writer(owner)
            .execute(
                "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT);
             INSERT INTO notes VALUES (1, ?);
             INSERT INTO journal(kind,note) SELECT 'watch', body FROM notes RETURNING id;",
                vec![vec![], vec![Value::Text(note.into())], vec![]],
            )
            .await
            .unwrap();
        assert_eq!(results[2].rows, vec![vec![Value::Integer(1)]]);
        assert_eq!(
            sql.read(owner, "SELECT [JoUrNaL].rowid, note FROM [JoUrNaL]", vec![])
                .await
                .unwrap()
                .rows,
            vec![vec![Value::Integer(1), Value::Text(note.into())]]
        );
    }

    let page = PageCall {
        sql: &sql,
        owner: "a",
    };
    let app_query = "SELECT j.note, i.title, r.db_root
                     FROM thread_journal j JOIN issues i ON i.parent_thread_id=j.thread_id
                     JOIN thread_db_roots r ON r.thread_id=j.thread_id ORDER BY j.thread_id";
    let both = db
        .query_all(app_query, (), |row| {
            Ok((row.text(0)?, row.text(1)?, row.text(2)?))
        })
        .await
        .unwrap();
    assert_eq!(
        both,
        [
            (
                "A".to_string(),
                "Issue A".to_string(),
                "cairn://p/alpha/t/probe/db".to_string()
            ),
            (
                "B".to_string(),
                "Issue B".to_string(),
                "cairn://p/beta/t/probe/db".to_string()
            ),
        ]
    );
    assert!(page.read(app_query).await.is_err());
    assert_eq!(
        page.read("WITH journal(id) AS (VALUES (21)) SELECT id FROM journal")
            .await
            .unwrap()
            .rows,
        vec![vec![Value::Integer(21)]]
    );
    for read in [
        "WITH first AS (SELECT * FROM issues), issues AS (SELECT 21 AS id)
         SELECT id FROM first",
        "WITH first AS (
             SELECT 21 AS id FROM notes n JOIN notes m
             ON m.id = (SELECT id FROM issues)
         ), issues AS (SELECT 1 AS id) SELECT id FROM first",
    ] {
        assert_eq!(
            page.read(read).await.unwrap().rows,
            vec![vec![Value::Integer(21)]],
            "{read}",
        );
    }
    let updated = page
        .write(
            "WITH first AS (SELECT * FROM issues), issues AS (SELECT 'A' AS body)
             UPDATE notes SET body = (SELECT body FROM first) RETURNING body",
        )
        .await
        .unwrap();
    assert_eq!(updated[0].rows, vec![vec![Value::Text("A".into())]]);

    let real = page
        .read("WITH journal(id) AS (VALUES (21)) SELECT main.journal.id FROM main.journal")
        .await
        .unwrap();
    assert_eq!(real.rows, vec![vec![Value::Integer(1)]]);
    let joined = page
        .read(
            "SELECT main.journal.note, main.notes.body FROM main.journal
             JOIN main.notes ON main.journal.id = main.notes.id",
        )
        .await
        .unwrap();
    assert_eq!(
        joined.rows,
        vec![vec![Value::Text("A".into()), Value::Text("A".into())]]
    );
    for read in [
        "WITH journal(id) AS (VALUES (21)) SELECT main.journal.id FROM journal",
        "SELECT * FROM journal JOIN issues",
        "SELECT * FROM [journal] JOIN main.issues",
        "SELECT * FROM pragma_table_info('issues')",
    ] {
        assert!(page.read(read).await.is_err(), "{read}");
    }
    for starter in Starter::ALL {
        let physical = db
            .query_all(
                format!("PRAGMA table_info({})", starter.physical()),
                (),
                |row| row.text(1),
            )
            .await
            .unwrap();
        for column in physical {
            assert_ne!(
                starter.columns().contains(&column.as_str()),
                hidden_column(&column),
                "{}.{column} is either a thread's to see or hidden from its writes",
                starter.physical()
            );
        }
    }
    for write in [
        "UPDATE journal SET note = text_written_at",
        "UPDATE journal SET note = 'x' WHERE journal.TEXT_WRITTEN_AT IS NULL",
        "UPDATE journal SET note = 'x' RETURNING text_written_at",
        "DELETE FROM journal WHERE text_written_at IS NULL",
        "INSERT INTO journal(kind,note) VALUES ('watch','x') RETURNING text_written_at",
        "INSERT INTO journal(id,kind,note) VALUES (1,'watch','x')
         ON CONFLICT(id) DO UPDATE SET note = excluded.text_written_at",
        "UPDATE journal SET thread_id='b'",
        "INSERT INTO journal(kind,note) SELECT 'event', title FROM issues",
        "CREATE VIEW forbidden AS SELECT * FROM main.issues",
        "CREATE TRIGGER forbidden AFTER UPDATE ON notes BEGIN UPDATE issues SET title='changed'; END",
    ] {
        assert!(page.write(write).await.is_err(), "{write}");
    }
    for ddl in [
        "CREATE VIEW sized_view AS SELECT length(main.journal.note), id+1 FROM main.journal",
        "CREATE TABLE sized_table AS SELECT length(main.journal.note), id+1 FROM main.journal",
    ] {
        page.write(ddl).await.unwrap();
    }
    for relation in [
        "sized_view",
        "sized_table",
        "(SELECT length(main.journal.note), id+1 FROM main.journal)",
    ] {
        let result = page
            .read(&format!("SELECT * FROM {relation}"))
            .await
            .unwrap();
        assert_eq!(
            result.columns,
            ["length(main.journal.note)", "id+1"],
            "{relation}",
        );
        assert_eq!(
            result.rows,
            vec![vec![Value::Integer(1), Value::Integer(2)]],
            "{relation}",
        );
    }
    let schema = page
        .read("SELECT sql FROM sqlite_schema WHERE name='sized_view'")
        .await
        .unwrap();
    let [Value::Text(ddl)] = schema.rows[0].as_slice() else {
        panic!("unexpected catalog shape: {:?}", schema.rows);
    };
    assert!(ddl.contains("length(main.journal.note)"), "{ddl}");
    assert!(ddl.contains("id+1"), "{ddl}");
    assert!(!ddl.contains("thread_obj_"), "{ddl}");

    let mixed = page
        .read("SELECT *, length(note) FROM journal")
        .await
        .unwrap();
    assert_eq!(
        mixed.columns.last().map(String::as_str),
        Some("length(note)"),
    );

    page.write("CREATE VIEW recorded AS SELECT note FROM journal")
        .await
        .unwrap();
    page.write(
        "CREATE TRIGGER copy_note AFTER UPDATE ON notes BEGIN
             INSERT INTO notes VALUES (2, NEW.body);
         END",
    )
    .await
    .unwrap();
    let rows = page
        .write("UPDATE notes SET body='changed' WHERE id=1 RETURNING (SELECT note FROM journal)")
        .await
        .unwrap();
    assert_eq!(rows[0].columns, ["(SELECT note FROM journal)"]);
    assert_eq!(rows[0].rows, vec![vec![Value::Text("A".into())]]);
    let notes = page
        .read("SELECT body FROM notes ORDER BY id")
        .await
        .unwrap();
    assert_eq!(notes.rows, vec![vec![Value::Text("changed".into())]; 2]);
    assert_eq!(
        sql.read("b", "SELECT body FROM notes", vec![])
            .await
            .unwrap()
            .rows,
        vec![vec![Value::Text("B".into())]]
    );
    let schema = page
        .read("SELECT name, sql FROM sqlite_schema WHERE name='recorded'")
        .await
        .unwrap();
    let [Value::Text(name), Value::Text(ddl)] = schema.rows[0].as_slice() else {
        panic!("unexpected catalog shape: {:?}", schema.rows);
    };
    assert_eq!(name, "recorded");
    assert!(ddl.contains("journal"), "{ddl}");
    assert!(
        !ddl.contains("thread_obj_") && !ddl.contains("thread_id"),
        "{ddl}"
    );

    let refusal = page
        .write(
            "CREATE TRIGGER starter_insert AFTER INSERT ON notes BEGIN
                    INSERT INTO journal(kind,note) VALUES ('watch',NEW.body);
                END",
        )
        .await
        .unwrap_err();
    assert!(refusal.ends_with("Cairn assigns starter record ids when a write runs, but a stored trigger runs inside the SQL engine. Insert the row in the same thread write as the statement that would have fired the trigger."), "{refusal}");

    page.write(
        "CREATE TRIGGER starter_patch AFTER INSERT ON notes BEGIN
            UPDATE journal SET note=NEW.body WHERE id=NEW.id OR id=1;
         END",
    )
    .await
    .unwrap();
    page.write("INSERT INTO notes VALUES (3,'via trigger')")
        .await
        .unwrap();
    assert_eq!(
        page.read("SELECT note FROM journal").await.unwrap().rows,
        vec![vec![Value::Text("via trigger".into())]]
    );
    assert_eq!(
        sql.read("b", "SELECT note FROM journal", vec![])
            .await
            .unwrap()
            .rows,
        vec![vec![Value::Text("B".into())]]
    );
    let trigger_sql = page
        .read("SELECT sql FROM sqlite_schema WHERE name='starter_patch'")
        .await
        .unwrap();
    let Value::Text(trigger_sql) = &trigger_sql.rows[0][0] else {
        panic!("expected logical trigger SQL");
    };
    assert!(!trigger_sql.contains("thread_id"), "{trigger_sql}");

    let duplicate = page
        .write("INSERT INTO journal(id,kind,note) VALUES (1,'watch','duplicate')")
        .await
        .unwrap_err();
    assert!(duplicate.contains("journal.id"), "{duplicate}");
    assert!(!duplicate.contains("thread_"), "{duplicate}");

    let failed_batch = sql
        .writer("a")
        .execute(
            "CREATE TABLE not_committed (id INTEGER PRIMARY KEY);
             CREATE VIEW cannot_read_app AS SELECT id FROM issues;",
            vec![vec![], vec![]],
        )
        .await;
    assert!(failed_batch.is_err());
    assert!(page.read("SELECT * FROM not_committed").await.is_err());
    assert_eq!(
        db.query_one(
            "SELECT count(*) FROM thread_objects WHERE name='not_committed'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap(),
        0
    );

    page.write("UPDATE journal SET note='page' WHERE id=1 OR id=2")
        .await
        .unwrap();
    assert_eq!(
        page.read("SELECT note FROM recorded").await.unwrap().rows,
        vec![vec![Value::Text("page".into())]]
    );
    assert_eq!(
        sql.read("b", "SELECT note FROM journal", vec![])
            .await
            .unwrap()
            .rows,
        vec![vec![Value::Text("B".into())]]
    );

    assert_registry_lifecycle(&db, &sql).await;
}

async fn assert_registry_lifecycle(db: &LocalDb, sql: &ThreadSql<'_>) {
    let writer = sql.writer("a");
    writer
        .execute(
            "CREATE TABLE original (id INTEGER PRIMARY KEY, note TEXT);
             CREATE INDEX notes_index ON original (note);
             CREATE TRIGGER notes_trigger AFTER INSERT ON original BEGIN SELECT NEW.note; END;
             INSERT INTO original VALUES (1,'same identity');",
            vec![vec![]; 4],
        )
        .await
        .unwrap();
    let identity = db
        .query_one(
            "SELECT n FROM thread_objects WHERE name='original'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    writer
        .execute("ALTER TABLE original RENAME TO renamed", vec![vec![]])
        .await
        .unwrap();
    assert_eq!(
        sql.read("a", "SELECT note FROM renamed", vec![])
            .await
            .unwrap()
            .rows,
        vec![vec![Value::Text("same identity".into())]],
    );
    assert_eq!(
        db.query_one(
            "SELECT n FROM thread_objects WHERE name='renamed'",
            (),
            |row| row.i64(0)
        )
        .await
        .unwrap(),
        identity
    );
    writer
        .execute(
            "DROP TABLE renamed; CREATE TABLE original (id INTEGER PRIMARY KEY);",
            vec![vec![]; 2],
        )
        .await
        .unwrap();
    let registry = db
        .query_all(
            "SELECT n,name FROM thread_objects
             WHERE name IN ('original','renamed','notes_index','notes_trigger') ORDER BY n",
            (),
            |row| Ok((row.i64(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(registry.len(), 1);
    assert!(registry[0].0 > identity);
    assert_eq!(registry[0].1, "original");

    let error = db
        .execute_script("DELETE FROM threads WHERE id='a'")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("FOREIGN KEY"), "{error}");
    assert_eq!(
        sql.read("a", "SELECT count(*) FROM original", vec![])
            .await
            .unwrap()
            .rows,
        vec![vec![Value::Integer(0)]],
    );
}
