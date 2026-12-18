use turso::Value;

use super::LocalDb;

const SCHEMA: &str = "
    CREATE TABLE jobs (id TEXT PRIMARY KEY, current_turn_id TEXT);
    CREATE TABLE turns (id TEXT PRIMARY KEY, job_id TEXT NOT NULL, state TEXT NOT NULL,
                        predecessor_id TEXT);
    CREATE TABLE runs (id TEXT PRIMARY KEY, session_id TEXT);
    CREATE TABLE permission_requests (id TEXT PRIMARY KEY, run_id TEXT NOT NULL, job_id TEXT,
                                      turn_id TEXT, tool_use_id TEXT, status TEXT NOT NULL,
                                      tool_input TEXT, successor_turn_id TEXT);
    CREATE INDEX idx_pr_status ON permission_requests(status);
    CREATE INDEX idx_pr_run ON permission_requests(run_id);
    CREATE INDEX idx_pr_job ON permission_requests(job_id);
    INSERT INTO jobs VALUES ('ja', 'succ');
    INSERT INTO turns VALUES ('pred', 'ja', 'yielded', NULL), ('succ', 'ja', 'pending', 'pred');
    INSERT INTO runs VALUES ('r', 's');
    INSERT INTO permission_requests VALUES
      ('owner', 'r', 'ja', 'pred', 'toolu-owner', 'denied',
       '{\"kind\":\"authority_request\"}', 'succ'),
      ('inline', 'r', 'ja', 'pred', 'toolu-inline', 'allowed',
       '{\"kind\":\"authority_request\",\"origin\":null}', NULL);
";

const SUCCESSOR_INDEX: &str =
    "CREATE INDEX idx_pr_successor ON permission_requests(successor_turn_id);";

const RECOVERY_SHAPE: &str = "SELECT {select}
     FROM jobs j JOIN turns t ON t.id = j.current_turn_id
     JOIN permission_requests pr ON pr.job_id = j.id
     JOIN runs r ON r.id = pr.run_id
     WHERE t.state = 'pending' AND r.session_id IS NOT NULL
       AND pr.turn_id IN (t.predecessor_id, t.id) AND pr.status IN ('allowed', 'denied')
       AND ((CASE WHEN json_valid(pr.tool_input)
                  THEN json_extract(pr.tool_input, '$.verb') IS 'run' ELSE 0 END)
            OR ((CASE WHEN json_valid(pr.tool_input)
                      THEN json_extract(pr.tool_input, '$.kind') IS 'authority_request'
                      ELSE 0 END) AND {binding}))
     ORDER BY pr.id";

enum Store {
    Production(Box<LocalDb>),
    Default(turso::Connection),
}

impl Store {
    async fn first_column(&self, sql: &str, params: Vec<Value>) -> Vec<String> {
        fn cell(value: Value) -> String {
            match value {
                Value::Text(text) => text,
                Value::Integer(number) => number.to_string(),
                Value::Null => "NULL".to_string(),
                other => format!("{other:?}"),
            }
        }
        match self {
            Store::Production(db) => db
                .query_all(sql.to_string(), params, |row| Ok(cell(row.get_value(0)?)))
                .await
                .unwrap_or_else(|error| panic!("{sql}: {error}")),
            Store::Default(conn) => {
                let mut rows = conn
                    .query(sql, params)
                    .await
                    .unwrap_or_else(|error| panic!("{sql}: {error}"));
                let mut out = Vec::new();
                while let Some(row) = rows.next().await.unwrap() {
                    out.push(cell(row.get_value(0).unwrap()));
                }
                out
            }
        }
    }
}

async fn stores() -> Vec<(String, Store, tempfile::TempDir)> {
    let mut out = Vec::new();
    for indexed in [false, true] {
        let script = if indexed {
            format!("{SCHEMA}{SUCCESSOR_INDEX}")
        } else {
            SCHEMA.to_string()
        };
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(dir.path().join("null-safe.db"))
            .await
            .unwrap();
        db.execute_batch(&script).await.unwrap();
        out.push((
            format!("mvcc, successor index {indexed}"),
            Store::Production(Box::new(db)),
            dir,
        ));

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("null-safe.db");
        let database = turso::Builder::new_local(&path.to_string_lossy())
            .build()
            .await
            .unwrap();
        let conn = database.connect().unwrap();
        conn.execute_batch(&script).await.unwrap();
        out.push((
            format!("wal, successor index {indexed}"),
            Store::Default(conn),
            dir,
        ));
    }
    out
}

fn recovery(select: &str, binding: &str) -> String {
    RECOVERY_SHAPE
        .replace("{select}", select)
        .replace("{binding}", binding)
}

fn text(value: &str) -> Value {
    Value::Text(value.to_string())
}

#[tokio::test]
async fn the_engine_does_not_match_a_null_column_is_a_joined_column() {
    for (store, db, _dir) in stores().await {
        for select in [
            "pr.id, pr.run_id, pr.turn_id, r.session_id, t.job_id, t.id, pr.tool_use_id",
            "pr.id, pr.run_id, pr.turn_id, r.session_id, t.job_id, t.id",
        ] {
            assert_eq!(
                db.first_column(&recovery(select, "pr.successor_turn_id IS t.id"), vec![])
                    .await,
                ["owner"],
                "{store}, selecting {select}"
            );
            assert_eq!(
                db.first_column(&recovery(select, "pr.successor_turn_id = t.id"), vec![])
                    .await,
                ["owner"],
                "{store}, selecting {select}, under ="
            );
        }
    }
}

#[tokio::test]
async fn null_safe_comparisons_keep_sqlite_semantics_across_shapes() {
    let select = "pr.id";
    let cases: Vec<(&str, String, Vec<Value>, &[&str])> = vec![
        (
            "bare AND, no OR",
            "SELECT pr.id FROM jobs j JOIN turns t ON t.id = j.current_turn_id
               JOIN permission_requests pr ON pr.job_id = j.id
               WHERE pr.turn_id IN (t.predecessor_id, t.id) AND pr.successor_turn_id IS t.id
               ORDER BY pr.id"
                .to_string(),
            vec![],
            &["owner"],
        ),
        (
            "operands swapped",
            recovery(select, "t.id IS pr.successor_turn_id"),
            vec![],
            &["owner"],
        ),
        (
            "IS NOT across the join",
            recovery(select, "pr.successor_turn_id IS NOT t.id"),
            vec![],
            &["inline"],
        ),
        (
            "CROSS JOIN, pr outermost",
            "SELECT pr.id FROM permission_requests pr CROSS JOIN jobs j CROSS JOIN turns t
               WHERE j.id = pr.job_id AND t.id = j.current_turn_id
                 AND pr.turn_id IN (t.predecessor_id, t.id) AND pr.successor_turn_id IS t.id
               ORDER BY pr.id"
                .to_string(),
            vec![],
            &["owner"],
        ),
        (
            "CROSS JOIN, turns outermost",
            "SELECT pr.id FROM turns t CROSS JOIN jobs j CROSS JOIN permission_requests pr
               WHERE t.id = j.current_turn_id AND pr.job_id = j.id
                 AND pr.turn_id IN (t.predecessor_id, t.id) AND pr.successor_turn_id IS t.id
               ORDER BY pr.id"
                .to_string(),
            vec![],
            &["owner"],
        ),
        (
            "correlated EXISTS",
            "SELECT t.id FROM turns t WHERE EXISTS
               (SELECT 1 FROM permission_requests pr WHERE pr.successor_turn_id IS t.id)
               ORDER BY t.id"
                .to_string(),
            vec![],
            &["succ"],
        ),
        (
            "correlated NOT EXISTS",
            "SELECT t.id FROM turns t WHERE NOT EXISTS
               (SELECT 1 FROM permission_requests pr WHERE pr.successor_turn_id IS t.id)
               ORDER BY t.id"
                .to_string(),
            vec![],
            &["pred"],
        ),
        (
            "correlated EXISTS, NULL against NULL",
            "SELECT t.id FROM turns t WHERE EXISTS
               (SELECT 1 FROM permission_requests pr
                 WHERE pr.successor_turn_id IS t.predecessor_id)
               ORDER BY t.id"
                .to_string(),
            vec![],
            &["pred"],
        ),
        (
            "correlated NOT EXISTS, NULL against NULL",
            "SELECT t.id FROM turns t WHERE NOT EXISTS
               (SELECT 1 FROM permission_requests pr
                 WHERE pr.successor_turn_id IS t.predecessor_id)
               ORDER BY t.id"
                .to_string(),
            vec![],
            &["succ"],
        ),
        (
            "single table, col IS ?1 (value)",
            "SELECT id FROM permission_requests WHERE successor_turn_id IS ?1 ORDER BY id"
                .to_string(),
            vec![text("succ")],
            &["owner"],
        ),
        (
            "single table, col IS ?1 (NULL)",
            "SELECT id FROM permission_requests WHERE successor_turn_id IS ?1 ORDER BY id"
                .to_string(),
            vec![Value::Null],
            &["inline"],
        ),
        (
            "single table, col IS NOT ?1 (value)",
            "SELECT id FROM permission_requests WHERE successor_turn_id IS NOT ?1 ORDER BY id"
                .to_string(),
            vec![text("succ")],
            &["inline"],
        ),
        (
            "single table, col IS NOT ?1 (NULL)",
            "SELECT id FROM permission_requests WHERE successor_turn_id IS NOT ?1 ORDER BY id"
                .to_string(),
            vec![Value::Null],
            &["owner"],
        ),
        (
            "joined, col IS ?1 (value)",
            "SELECT pr.id FROM permission_requests pr JOIN jobs j ON j.id = pr.job_id
               WHERE pr.successor_turn_id IS ?1 ORDER BY pr.id"
                .to_string(),
            vec![text("succ")],
            &["owner"],
        ),
        (
            "joined, col IS NOT ?1 (value)",
            "SELECT pr.id FROM permission_requests pr JOIN jobs j ON j.id = pr.job_id
               WHERE pr.successor_turn_id IS NOT ?1 ORDER BY pr.id"
                .to_string(),
            vec![text("succ")],
            &["inline"],
        ),
        (
            "joined, col IS ?1 (NULL)",
            "SELECT pr.id FROM permission_requests pr JOIN jobs j ON j.id = pr.job_id
               WHERE pr.successor_turn_id IS ?1 ORDER BY pr.id"
                .to_string(),
            vec![Value::Null],
            &["inline"],
        ),
        (
            "joined, col IS NOT ?1 (NULL)",
            "SELECT pr.id FROM permission_requests pr JOIN jobs j ON j.id = pr.job_id
               WHERE pr.successor_turn_id IS NOT ?1 ORDER BY pr.id"
                .to_string(),
            vec![Value::Null],
            &["owner"],
        ),
        (
            "recovery shape, col IS ?1 (value)",
            recovery(select, "pr.successor_turn_id IS ?1"),
            vec![text("succ")],
            &["owner"],
        ),
        (
            "literal",
            "SELECT id FROM permission_requests WHERE successor_turn_id IS 'succ' ORDER BY id"
                .to_string(),
            vec![],
            &["owner"],
        ),
        (
            "json_extract of a missing or null key IS 'lit'",
            "SELECT id FROM permission_requests
               WHERE json_extract(tool_input, '$.origin') IS 'terminal' ORDER BY id"
                .to_string(),
            vec![],
            &[],
        ),
        (
            "json_extract of a missing or null key IS NOT 'lit'",
            "SELECT id FROM permission_requests
               WHERE json_extract(tool_input, '$.origin') IS NOT 'terminal' ORDER BY id"
                .to_string(),
            vec![],
            &["inline", "owner"],
        ),
        (
            "IS as a selected value",
            "SELECT pr.id || ':' || (pr.successor_turn_id IS t.id)
               FROM permission_requests pr JOIN turns t ON t.id = 'succ' ORDER BY pr.id"
                .to_string(),
            vec![],
            &["inline:0", "owner:1"],
        ),
    ];
    for (store, db, _dir) in stores().await {
        for (shape, sql, params, expected) in &cases {
            assert_eq!(
                db.first_column(sql, params.clone()).await,
                *expected,
                "{store}: {shape}"
            );
        }
    }
}
