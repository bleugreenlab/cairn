use cairn_core::internal::resource_support::sql_policy::*;

#[test]
fn create_index_parsing_keeps_terms_uniqueness_and_predicate() {
    assert_eq!(
            parse_create_index(
                "create unique index if not exists \"odd (name\" on [t](\n  a COLLATE NOCASE,\n  b DESC\n)\nwhere state IN ('pending',\n   'two  spaces')"
            ),
            Some(IndexDefinition {
                unique: true,
                terms: vec!["a COLLATE NOCASE".into(), "b DESC".into()],
                predicate: Some("state IN ('pending', 'two  spaces')".into()),
            })
        );
    assert_eq!(
        parse_create_index("CREATE INDEX e ON t(lower(name), coalesce(a, ','))"),
        Some(IndexDefinition {
            unique: false,
            terms: vec!["lower(name)".into(), "coalesce(a, ',')".into()],
            predicate: None,
        })
    );
    for unparseable in [
        "CREATE TABLE t(a)",
        "CREATE INDEX i ON t()",
        "CREATE INDEX i ON t(a",
        "CREATE INDEX i ON t(a) WHEREVER",
        "CREATE INDEX i ON t(a) WHERE",
    ] {
        assert_eq!(parse_create_index(unparseable), None, "{unparseable}");
    }
}

#[test]
fn parameter_count_follows_sqlite_numbering() {
    for (sql, expected) in [
        ("INSERT INTO t VALUES ('?', \"?\", [?], ?) -- ?", 1),
        ("SELECT ? /* ? ? */ + ?", 2),
        ("SELECT ?3", 3),
        ("SELECT ?2, ?", 3),
        ("SELECT ?1, ?1", 1),
        ("UPDATE t SET a = :v, b = :v WHERE id = :id", 2),
        ("SELECT @a, $b, :c", 3),
        ("SELECT price$ FROM t WHERE x = ?", 1),
        ("SELECT '2020-01-01 10:30'", 0),
    ] {
        assert_eq!(parameter_count(sql), expected, "{sql}");
    }
}

#[test]
fn statement_target_attributes_every_write_form() {
    let cases = [
        (
            "INSERT INTO attempts(problem) VALUES (?)",
            Some(("attempts", "insert")),
        ),
        (
            "insert or replace into \"we ird\" values (1)",
            Some(("we ird", "insert")),
        ),
        (
            "REPLACE INTO attempts VALUES (1)",
            Some(("attempts", "insert")),
        ),
        ("UPDATE attempts SET x = 1", Some(("attempts", "update"))),
        (
            "UPDATE OR IGNORE [attempts] SET x = 1",
            Some(("attempts", "update")),
        ),
        (
            "DELETE FROM `attempts` WHERE id = 1",
            Some(("attempts", "delete")),
        ),
        (
            "CREATE TEMP TABLE IF NOT EXISTS scratch(id)",
            Some(("scratch", "update")),
        ),
        (
            "DROP TABLE IF EXISTS attempts",
            Some(("attempts", "update")),
        ),
        (
            "ALTER TABLE attempts ADD COLUMN lang TEXT",
            Some(("attempts", "update")),
        ),
        (
            "WITH x AS (SELECT 1) INSERT INTO attempts SELECT * FROM x",
            None,
        ),
        ("CREATE INDEX idx ON attempts(problem)", None),
        ("INSERT INTO main.attempts VALUES (1)", None),
    ];
    for (sql, expected) in cases {
        let got = statement_target(sql);
        assert_eq!(
            got.as_ref()
                .map(|(table, action)| (table.as_str(), *action)),
            expected,
            "{sql}"
        );
    }
}

#[test]
fn referenced_tables_are_the_named_tables_and_what_named_views_read() {
    let table = |name: &str| CatalogEntry {
        name: name.to_string(),
        view_sql: None,
    };
    let catalog = [
        table("issues"),
        table("comments"),
        table("jobs"),
        table("Labels"),
        CatalogEntry {
            name: "issue_list".to_string(),
            view_sql: Some(
                "CREATE VIEW issue_list AS SELECT i.*, l.name FROM issues i JOIN labels l"
                    .to_string(),
            ),
        },
        CatalogEntry {
            name: "looped".to_string(),
            view_sql: Some("CREATE VIEW looped AS SELECT * FROM looped, jobs".to_string()),
        },
    ];
    assert_eq!(
        referenced_tables(
            "SELECT c.body FROM \"comments\" c JOIN [ISSUES] i ON i.id = c.issue_id",
            &catalog
        ),
        ["comments", "issues"]
    );
    assert_eq!(
        referenced_tables("SELECT * FROM issue_list", &catalog),
        ["Labels", "issues"]
    );
    assert_eq!(
        referenced_tables("SELECT * FROM looped", &catalog),
        ["jobs"]
    );
    assert_eq!(
        referenced_tables("SELECT 'jobs' -- comments\n, 1", &catalog),
        Vec::<String>::new()
    );
}

#[test]
fn splitting_ignores_semicolons_inside_sql_syntax() {
    assert_eq!(
        split_statements("INSERT INTO x VALUES ('a;b'); -- ;\nSELECT [semi;colon] FROM x;"),
        [
            "INSERT INTO x VALUES ('a;b')",
            "-- ;\nSELECT [semi;colon] FROM x"
        ]
    );
}

#[test]
fn read_policy_uses_the_shared_splitter() {
    assert!(validate_read_only_sql("SELECT ';' /* ; */").is_ok());
}
