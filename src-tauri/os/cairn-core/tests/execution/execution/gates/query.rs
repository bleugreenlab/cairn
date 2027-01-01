use cairn_core::execution::gates::query_testing::QuerySpec;
use cairn_core::routes::TriggerClause;
use cairn_core_base::storage::LocalDb;
use serde_json::json;

fn spec(sql: &str, comparison: &str, threshold: serde_json::Value) -> Result<QuerySpec, String> {
    QuerySpec::parse(&TriggerClause::from([
        ("sql".into(), json!(sql)),
        ("comparison".into(), json!(comparison)),
        ("threshold".into(), threshold),
    ]))
}

#[test]
fn comparisons_use_the_numeric_threshold() {
    for (comparison, expected) in [
        ("<", [true, false, false]),
        ("<=", [true, true, false]),
        (">", [false, false, true]),
        (">=", [false, true, true]),
        ("=", [false, true, false]),
        ("!=", [true, false, true]),
    ] {
        let query = spec("SELECT 1", comparison, json!(1)).unwrap();
        assert_eq!(query.comparison(), comparison);
        assert_eq!([0., 1., 2.].map(|value| query.matches(value)), expected);
    }
    assert!(spec("SELECT 1", "==", json!(1)).is_err());
    assert!(spec("SELECT 1", "=", json!("1")).is_err());
}

#[test]
fn only_one_read_statement_is_allowed() {
    for sql in [
        "DELETE FROM issues",
        "WITH x AS (SELECT 1) DELETE FROM issues",
        "SELECT 1; SELECT 2",
        "PRAGMA table_list",
        "EXPLAIN SELECT 1",
        "SELECT ?",
    ] {
        assert!(spec(sql, "=", json!(1)).is_err(), "{sql}");
    }
    assert!(spec(
        "/* ; */ WITH x AS (SELECT 1) SELECT * FROM x;",
        "=",
        json!(1)
    )
    .is_ok());
}

#[tokio::test]
async fn requires_exactly_one_finite_numeric_value() {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open(dir.path().join("gates.db")).await.unwrap();
    let query = |sql| spec(sql, "=", json!(0)).unwrap();
    assert_eq!(query("SELECT 1").read(&db).await.unwrap(), 1.);
    assert_eq!(query("SELECT 1.25").read(&db).await.unwrap(), 1.25);
    for (sql, diagnostic) in [
        ("SELECT 1 WHERE 0", "no rows"),
        ("SELECT 1, 2", "one column"),
        ("SELECT 1 UNION ALL SELECT 2", "one row"),
        ("SELECT NULL", "finite numeric"),
        ("SELECT '1'", "finite numeric"),
        ("SELECT x'31'", "finite numeric"),
        ("SELECT 1e999", "finite numeric"),
        ("SELECT missing_column", "missing_column"),
        (
            "SELECT count(*) FROM security_keys",
            "no ad hoc read may reach it",
        ),
    ] {
        let error = query(sql).read(&db).await.unwrap_err();
        assert!(error.contains(diagnostic), "{sql}: {error}");
    }
}
