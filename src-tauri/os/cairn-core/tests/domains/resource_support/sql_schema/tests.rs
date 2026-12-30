use cairn_core::internal::resource_support::sql_schema::*;
use cairn_core_base::threads::db_schema::quote_identifier;
use cairn_db::storage::LocalDb;

#[tokio::test]
async fn source_is_deterministic_dependency_ordered_and_labels_ownership() {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open(dir.path().join("source.db")).await.unwrap();
    db.execute_batch(
            "CREATE TABLE z_agent(id INTEGER PRIMARY KEY, value TEXT);\n\
             CREATE TABLE _cairn_rulings(id INTEGER PRIMARY KEY);\n\
             CREATE UNIQUE INDEX z_agent_value ON z_agent(value);\n\
             CREATE TRIGGER z_agent_insert AFTER INSERT ON z_agent BEGIN UPDATE z_agent SET value = NEW.value || '; from trigger' WHERE id = NEW.id; END;\n\
             CREATE VIEW z_agent_values AS SELECT value FROM z_agent;",
        )
        .await
        .unwrap();

    let first = render_source(&db).await.unwrap();
    assert_eq!(first, render_source(&db).await.unwrap());
    assert!(first.contains("-- cairn-owned table: _cairn_rulings"));
    let table = first.find("table: z_agent").unwrap();
    let view = first.find("view: z_agent_values").unwrap();
    let index = first.find("index: z_agent_value").unwrap();
    let trigger = first.find("trigger: z_agent_insert").unwrap();
    assert!(table < view && view < index && index < trigger);

    let replay_dir = tempfile::tempdir().unwrap();
    let replay = LocalDb::open(replay_dir.path().join("replay.db"))
        .await
        .unwrap();
    replay.execute_batch(&first).await.unwrap();
    assert_eq!(render_source(&replay).await.unwrap(), first);
    replay
        .execute("INSERT INTO z_agent(value) VALUES ('hello')", ())
        .await
        .unwrap();
    assert_eq!(
        replay
            .query_opt_text("SELECT value FROM z_agent_values", ())
            .await
            .unwrap(),
        Some("hello; from trigger".to_string())
    );
    assert!(
        replay
            .execute(
                "INSERT INTO z_agent(value) VALUES ('hello; from trigger')",
                ()
            )
            .await
            .is_err(),
        "the replayed unique index must still enforce uniqueness"
    );
}

#[tokio::test]
async fn source_replays_autoincrement_without_exporting_engine_storage() {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open(dir.path().join("sequence.db")).await.unwrap();
    db.execute_batch("CREATE TABLE docs(id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT);")
        .await
        .unwrap();
    let source = render_source(&db).await.unwrap();
    assert!(source.contains("AUTOINCREMENT"));
    assert!(!source.contains("__turso_internal_"));
    assert!(!source.contains("sqlite_sequence"));

    let replay = LocalDb::open(dir.path().join("sequence-replay.db"))
        .await
        .unwrap();
    replay.execute_batch(&source).await.unwrap();
    assert_eq!(render_source(&replay).await.unwrap(), source);
    replay
        .execute_script(
            "INSERT INTO docs(body) VALUES ('first'); DELETE FROM docs;
                               INSERT INTO docs(body) VALUES ('second');",
        )
        .await
        .unwrap();
    assert_eq!(
        replay
            .query_opt_i64("SELECT id FROM docs", ())
            .await
            .unwrap(),
        Some(2)
    );
}

#[tokio::test]
async fn overview_counts_tables_and_elides_wide_columns_only_in_the_listing() {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open(dir.path().join("schema.db")).await.unwrap();
    let columns = (0..20)
        .map(|i| format!("c{i} TEXT"))
        .collect::<Vec<_>>()
        .join(", ");
    db.execute_batch(&format!("CREATE TABLE wide(id INTEGER PRIMARY KEY, {columns}); INSERT INTO wide(id) VALUES(1); CREATE TABLE small(value TEXT NOT NULL DEFAULT 'x');")).await.unwrap();

    let detail = render_overview(
        &db,
        &OverviewParams {
            table: Some("wide".into()),
            offset: 0,
            limit: Some(1),
            described: false,
        },
    )
    .await
    .unwrap();
    assert!(detail.body.contains("c19 TEXT"));
}

fn detail(table: &str) -> OverviewParams {
    OverviewParams {
        table: Some(table.to_string()),
        offset: 0,
        limit: Some(1),
        described: false,
    }
}

fn listed_indexes(body: &str) -> Vec<(String, String)> {
    let mut indexes: Vec<(String, String)> = body
        .lines()
        .filter_map(|line| line.strip_prefix("  "))
        .map(|line| {
            let mut words = line.split_whitespace();
            words.by_ref().find(|word| *word == "index").unwrap();
            let name = words.next().unwrap().trim_end_matches(':').to_string();
            (name, line.to_string())
        })
        .collect();
    indexes.sort();
    indexes
}

async fn catalog_indexes(db: &LocalDb, table: &str) -> Vec<(String, Option<String>)> {
    db.query_all(
        "SELECT name, sql FROM sqlite_schema \
             WHERE type = 'index' AND tbl_name = ?1 ORDER BY name",
        cairn_db::turso::params![table.to_string()],
        |row| Ok((row.get::<String>(0)?, row.get::<Option<String>>(1)?)),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn overview_sizes_tables_by_rowid_high_water_one_read_per_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open(dir.path().join("sizes.db")).await.unwrap();
    db.execute_batch(
        "CREATE TABLE sparse(id INTEGER PRIMARY KEY, value TEXT);
             INSERT INTO sparse(id, value) VALUES (1, 'a'), (1000, 'b');
             CREATE TABLE bare(value TEXT);
             INSERT INTO bare(value) VALUES ('x'), ('y'), ('z');
             CREATE TABLE vacant(value TEXT);
             CREATE TABLE shadowed(rowid TEXT, value TEXT);
             INSERT INTO shadowed(rowid, value) VALUES ('r', 'v');",
    )
    .await
    .unwrap();

    let before = db.read_transaction_count();
    let listing = render_overview(
        &db,
        &OverviewParams {
            table: None,
            offset: 0,
            limit: Some(OVERVIEW_DEFAULT_TABLES),
            described: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        db.read_transaction_count() - before,
        listing.shown_tables,
        "each table is described in exactly one read of its own; the catalog in none"
    );

    let before = db.read_transaction_count();
    render_overview(&db, &detail("sparse")).await.unwrap();
    assert_eq!(db.read_transaction_count() - before, 1);
}

async fn program(db: &LocalDb, sql: &str) -> Vec<(i64, String, i64)> {
    db.query_all(format!("EXPLAIN {sql}"), (), |row| {
        Ok((
            row.get::<i64>(0)?,
            row.get::<String>(1)?,
            row.get::<i64>(3)?,
        ))
    })
    .await
    .unwrap()
}

fn iterates_rows(program: &[(i64, String, i64)]) -> bool {
    program.iter().any(|(edge, op, start)| {
        (op == "Next" || op == "Prev")
            && !program
                .iter()
                .any(|(at, inner, to)| inner == "Goto" && (*start..*edge).contains(at) && to > edge)
    })
}

#[tokio::test]
async fn rowid_high_water_is_a_seek_not_a_scan() {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open(dir.path().join("seek.db")).await.unwrap();
    db.execute_batch("CREATE TABLE big(id INTEGER PRIMARY KEY, value TEXT);")
        .await
        .unwrap();

    let seek = program(&db, &rowid_high_water_sql(&quote_identifier("big"))).await;
    assert!(seek.iter().any(|(_, op, _)| op == "Last"), "{seek:?}");
    assert!(
        !iterates_rows(&seek),
        "max(rowid) must read one row: {seek:?}"
    );

    let scan = program(&db, "SELECT max(value) FROM big").await;
    assert!(iterates_rows(&scan), "control must iterate rows: {scan:?}");
}

#[tokio::test]
async fn table_detail_marks_every_kind_of_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open(dir.path().join("indexes.db")).await.unwrap();
    db.execute_batch(
            "CREATE TABLE items(id INTEGER PRIMARY KEY, sku TEXT UNIQUE, name TEXT, owner TEXT, state TEXT);
             CREATE INDEX items_owner ON items(owner);
             CREATE UNIQUE INDEX items_name ON items(name);
             CREATE INDEX items_open ON items(owner, state)
               WHERE state <> 'closed';
             CREATE INDEX items_lower_name ON items(lower(name));",
        )
        .await
        .unwrap();

    let body = render_overview(&db, &detail("items")).await.unwrap().body;
    let catalog = catalog_indexes(&db, "items").await;
    let autoindex = catalog
        .iter()
        .find(|(_, sql)| sql.is_none())
        .map(|(name, _)| name.clone())
        .expect("the UNIQUE column constraint has an autoindex");
    let lines: std::collections::BTreeMap<String, String> =
        listed_indexes(&body).into_iter().collect();
    let mut expected_names = vec![
        "items_lower_name".to_string(),
        "items_name".to_string(),
        "items_open".to_string(),
        "items_owner".to_string(),
        autoindex.clone(),
    ];
    expected_names.sort();
    assert_eq!(
        lines.keys().cloned().collect::<Vec<_>>(),
        expected_names,
        "{body}"
    );
}

#[tokio::test]
async fn the_overview_document_lists_tables_and_details_one_with_the_row_engines_columns() {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open(dir.path().join("document.db")).await.unwrap();
    db.execute_batch(
            "CREATE TABLE attempts(id INTEGER PRIMARY KEY, problem TEXT NOT NULL, code TEXT, created_at INTEGER NOT NULL DEFAULT 0);
             CREATE INDEX attempts_problem ON attempts(problem);
             CREATE TABLE commits(sha TEXT PRIMARY KEY, subject TEXT NOT NULL);
             CREATE TABLE pairs(a TEXT, b TEXT, PRIMARY KEY (a, b));
             INSERT INTO attempts(problem) VALUES ('o'), ('p'), ('q');
             DELETE FROM attempts WHERE id = 1;",
        )
        .await
        .unwrap();
    let params = |table: Option<&str>| OverviewParams {
        table: table.map(str::to_string),
        offset: 0,
        limit: Some(OVERVIEW_DEFAULT_TABLES),
        described: false,
    };
    let root = "cairn://p/cairn/t/db";

    let before = db.read_transaction_count();
    let listing = overview_document(&db, &params(None), root, true)
        .await
        .unwrap();
    assert_eq!(
        db.read_transaction_count() - before,
        3,
        "one read per table, as the text overview"
    );
    let listing: serde_json::Value = serde_json::from_str(&listing.body).unwrap();
    assert_eq!(listing["uri"], root);
    assert_eq!(listing["writable"], true);
    assert_eq!(listing["total"], 3);
    assert_eq!(
        listing["tables"],
        serde_json::json!([
            {"name": "attempts", "maxRowid": 3, "rows": 2, "primaryKey": "id"},
            {"name": "commits", "maxRowid": null, "rows": 0, "primaryKey": "sha"},
            {"name": "pairs", "maxRowid": null, "rows": 0, "primaryKey": null},
        ])
    );

    let unwritable = overview_document(&db, &params(None), "cairn://db", false)
        .await
        .unwrap();
    let unwritable: serde_json::Value = serde_json::from_str(&unwritable.body).unwrap();
    assert_eq!(
        unwritable["tables"][0],
        serde_json::json!({"name": "attempts", "maxRowid": 3, "primaryKey": "id"})
    );

    let detail = overview_document(&db, &params(Some("attempts")), root, false)
        .await
        .unwrap();
    let detail: serde_json::Value = serde_json::from_str(&detail.body).unwrap();
    assert_eq!(detail["writable"], false);
    let columns = &detail["tables"][0]["columns"];
    assert_eq!(
        columns[0],
        serde_json::json!({"name": "id", "type": "INTEGER", "notNull": false, "default": null,
                               "primaryKey": true, "generated": true, "requiredForInsert": false})
    );
    assert_eq!(columns[1]["requiredForInsert"], true, "{columns}");
    assert_eq!(columns[2]["requiredForInsert"], false, "{columns}");
    assert_eq!(
        columns[3]["requiredForInsert"], false,
        "a default answers for a NOT NULL column: {columns}"
    );
    assert_eq!(
        detail["tables"][0]["indexes"],
        serde_json::json!(["index attempts_problem (problem)"])
    );

    let commits = overview_document(&db, &params(Some("commits")), root, true)
        .await
        .unwrap();
    let commits: serde_json::Value = serde_json::from_str(&commits.body).unwrap();
    assert_eq!(
        commits["tables"][0]["columns"][0]["requiredForInsert"], true,
        "a text key is the row's address, so an insert names it"
    );

    let missing = overview_document(&db, &params(Some("nope")), root, true)
        .await
        .unwrap();
    let missing: serde_json::Value = serde_json::from_str(&missing.body).unwrap();
    assert_eq!(missing["tables"], serde_json::json!([]));
}

#[tokio::test]
async fn overview_hides_app_tables_without_treating_underscore_as_a_wildcard() {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open(dir.path().join("schema.db")).await.unwrap();
    db.execute_batch(
        "CREATE TABLE _cairn_internal(id INTEGER);
             CREATE TABLE cairn_schema_migrations(version TEXT);
             CREATE TABLE xcairn_notes(id INTEGER);
             CREATE TABLE sqlitex_notes(id INTEGER);
             CREATE TABLE xxturso_internal_notes(id INTEGER);",
    )
    .await
    .unwrap();

    let overview = render_overview(
        &db,
        &OverviewParams {
            table: None,
            offset: 0,
            limit: Some(OVERVIEW_DEFAULT_TABLES),
            described: false,
        },
    )
    .await
    .unwrap();
    assert_eq!((overview.shown_tables, overview.total_tables), (3, 3));
    for table in ["sqlitex_notes", "xcairn_notes", "xxturso_internal_notes"] {
        assert!(overview.body.contains(&format!("{table}(")));
        assert!(render_source(&db)
            .await
            .unwrap()
            .contains(&format!("-- agent-owned table: {table}\n")));
    }
    assert!(!overview.body.contains("__turso_internal_"));
    assert!(!overview.body.contains("_cairn_internal("));

    for (offset, shown, prefix) in [(1, 1, "xcairn_notes("), (3, 0, "(no user tables)")] {
        let page = render_overview(
            &db,
            &OverviewParams {
                table: None,
                offset,
                limit: Some(1),
                described: false,
            },
        )
        .await
        .unwrap();
        assert_eq!((page.shown_tables, page.total_tables), (shown, 3));
        assert!(page.body.starts_with(prefix));
    }
    for table in [
        "__turso_internal_mvcc_meta",
        "_cairn_internal",
        "cairn_schema_migrations",
    ] {
        let detail = render_overview(
            &db,
            &OverviewParams {
                table: Some(table.to_string()),
                offset: 0,
                limit: Some(1),
                described: false,
            },
        )
        .await
        .unwrap();
        assert_eq!((detail.shown_tables, detail.total_tables), (0, 0));
    }
}
