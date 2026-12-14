use std::collections::{BTreeMap, BTreeSet};

use super::{
    catalog, insert_expand, is_ddl, pragma_argument, pragma_by_name, render_sql,
    resolve::{ddl, CatalogSources, Resolver},
    resolve_regular, verify, Mode, Object, ObjectKind, Starter,
};
use crate::resource_support::sql_policy::parameter_count;
use cairn_db::storage::LocalDb;
use serde::Deserialize;
use turso_ast::{Cmd, Stmt};
use turso_parser::parser::Parser;

fn parse(sql: &str) -> Result<Vec<Cmd>, String> {
    let mut parser = Parser::new(sql.as_bytes());
    let mut commands = Vec::new();
    while let Some(command) = parser.next_cmd().map_err(|error| error.to_string())? {
        commands.push(command);
    }
    Ok(commands)
}

fn check_round_trip(sql: &str) -> Result<(), String> {
    let before = parse(sql).map_err(|error| format!("input parse: {error}"))?;
    if before.is_empty() {
        return Err("input has no SQL statements".to_string());
    }
    for command in before {
        checked_output(&command)?;
    }
    Ok(())
}

fn checked_output(command: &Cmd) -> Result<String, String> {
    let printed =
        render_sql(command).map_err(|error| format!("{error}\nordinary SQL: {command}"))?;
    let after = parse(&printed)
        .map_err(|error| format!("printed SQL parse: {error}\nprinted: {printed}"))?;
    if after.as_slice() != std::slice::from_ref(command) {
        return Err(format!(
            "printed SQL changes the AST\nprinted: {printed}\nbefore: {command:?}\nafter: {after:?}"
        ));
    }
    Ok(printed)
}

fn assert_round_trips<'a>(examples: impl IntoIterator<Item = (&'a str, &'a str)>) {
    let failures: Vec<_> = examples
        .into_iter()
        .filter_map(|(source, sql)| {
            check_round_trip(sql)
                .err()
                .map(|error| format!("{source}\n{sql}\n{error}"))
        })
        .collect();
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

#[test]
fn thread_db_skill_sql_round_trips() {
    let examples: Vec<SqlExample> = serde_json::from_str(include_str!("skill_sql.json")).unwrap();
    // Both migration examples select from registrable thread tables. App-only
    // examples do not acquire registry entries just to make the gate pass.
    let objects = ["notes", "headlines_own"].map(|name| Object {
        n: if name == "notes" { 1 } else { 2 },
        name: name.into(),
        kind: ObjectKind::Table,
        of_table: None,
    });
    let resolver = Resolver {
        tenant: "skill-owner",
        objects: &objects,
        catalog: None,
        missing_catalog: None,
        reverse: false,
        persistent: false,
    };
    let expectations = [
        Some("no such table: thread_moves"),
        None,
        None,
        None,
        Some("no such table: tool_invocations"),
        None,
        None,
    ];
    assert_eq!(examples.len(), expectations.len());
    for (example, refusal) in examples.iter().zip(expectations) {
        check_regular_example(example, &resolver, refusal);
    }
}

fn check_regular_example(example: &SqlExample, resolver: &Resolver<'_>, refusal: Option<&str>) {
    check_round_trip(&example.sql).unwrap_or_else(|error| panic!("{}: {error}", example.source));
    let mut refused = false;
    for command in parse(&example.sql).unwrap() {
        let source_slots = parameter_count(&checked_output(&command).unwrap());
        let Cmd::Stmt(stmt) = command else {
            panic!("expected a statement: {}", example.source);
        };
        match checked_regular(stmt, resolver, source_slots) {
            Ok(()) => {}
            Err(error) if refusal.is_some_and(|expected| error.contains(expected)) => {
                refused = true;
            }
            Err(error) => panic!("{}: {error}", example.source),
        }
    }
    assert_eq!(
        refused,
        refusal.is_some(),
        "{}: {refusal:?}",
        example.source
    );
}

fn checked_regular(
    mut stmt: Stmt,
    resolver: &Resolver<'_>,
    source_slots: usize,
) -> Result<(), String> {
    let (expanded, mode) =
        resolve_regular(&mut stmt, Mode::Write, resolver).map_err(|error| error.to_string())?;
    if expanded {
        insert_expand::prepare(stmt, resolver.tenant, resolver.objects, source_slots)
            .map_err(|error| error.to_string())?;
    } else {
        let printed = checked_output(&Cmd::Stmt(stmt))?;
        verify::verify(&printed, mode, resolver.tenant, resolver.objects)
            .map_err(|error| format!("{error}\n{printed}"))?;
    }
    Ok(())
}

#[test]
fn thread_db_unattended_sql_round_trips() {
    let examples: Vec<SqlExample> =
        serde_json::from_str(include_str!("unattended_sql.json")).unwrap();
    let live: LiveCorpus = serde_json::from_str(include_str!("live_sql.json")).unwrap();
    let ddl = live_ddl_statements(&live.ddl);
    let objects = live_table_registry(&ddl);
    let catalog = CatalogSources {
        schema: Some(catalog::empty_schema_projection().unwrap()),
        ..CatalogSources::default()
    };
    let resolver = Resolver {
        tenant: "unattended-owner",
        objects: &objects,
        catalog: Some(&catalog),
        missing_catalog: None,
        reverse: false,
        persistent: false,
    };
    assert_eq!(examples.len(), 64);
    for (i, example) in examples.iter().enumerate() {
        assert_eq!(
            example.source,
            format!("anonymous unattended-source corpus {}", i + 1),
        );
        // The census has no DDL for the historical probe, and the legacy
        // starter has a timestamp named ts rather than created_at.
        let refusal = match i + 1 {
            48 => Some("no such table: probe943"),
            62 => Some("no such column: created_at"),
            _ => None,
        };
        check_regular_example(example, &resolver, refusal);
    }
    for query in live.saved_queries {
        check_regular_example(&query, &resolver, Some("no such table: tool_invocations"));
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LiveCorpus {
    stores_visited: usize,
    cairn_project_stores_visited: usize,
    unreadable_stores: usize,
    null_sql_by_kind: BTreeMap<String, usize>,
    ddl: Vec<Ddl>,
    saved_queries: Vec<SqlExample>,
}

#[derive(Deserialize)]
struct Ddl {
    kind: String,
    occurrences: usize,
    sql: String,
}

#[derive(Deserialize)]
struct SqlExample {
    source: String,
    sql: String,
}

#[tokio::test]
async fn thread_db_live_sql_round_trips() {
    let live: LiveCorpus = serde_json::from_str(include_str!("live_sql.json")).unwrap();
    assert_eq!(live.stores_visited, 107);
    assert_eq!(live.cairn_project_stores_visited, 38);
    assert_eq!(live.unreadable_stores, 0);
    assert_eq!(
        live.null_sql_by_kind,
        BTreeMap::from([("index".into(), 129)])
    );
    assert_eq!(live.ddl.len(), 98);
    let mut occurrences_by_kind = BTreeMap::new();
    for ddl in &live.ddl {
        *occurrences_by_kind.entry(ddl.kind.as_str()).or_insert(0) += ddl.occurrences;
    }
    assert_eq!(
        occurrences_by_kind,
        BTreeMap::from([("index", 435), ("table", 813), ("trigger", 856)])
    );
    assert_eq!(live.saved_queries.len(), 1);
    assert_round_trips(
        live.ddl
            .iter()
            .map(|ddl| (ddl.kind.as_str(), ddl.sql.as_str()))
            .chain(
                live.saved_queries
                    .iter()
                    .map(|query| (query.source.as_str(), query.sql.as_str())),
            ),
    );
    check_live_ddl_resolution(&live.ddl).await;
}

fn live_ddl_statements(ddl: &[Ddl]) -> Vec<(&Ddl, Stmt)> {
    ddl.iter()
        .map(|record| {
            let [command]: [Cmd; 1] = parse(&record.sql).unwrap().try_into().unwrap();
            let Cmd::Stmt(stmt) = command else {
                panic!("expected live DDL: {}", record.sql);
            };
            (record, stmt)
        })
        .collect()
}

fn live_table_registry(statements: &[(&Ddl, Stmt)]) -> Vec<Object> {
    // The census aggregates distinct DDL across stores. Use it to supply a
    // synthetic registry of known custom table names, not a single live schema.
    let names: BTreeSet<_> = statements
        .iter()
        .filter_map(|(_, stmt)| match stmt {
            Stmt::CreateTable { tbl_name, .. }
                if live_ddl_refusal(tbl_name.name.as_str()).is_none() =>
            {
                Some(tbl_name.name.as_str().to_ascii_lowercase())
            }
            _ => None,
        })
        .collect();
    names
        .into_iter()
        .enumerate()
        .map(|(i, name)| Object {
            n: 10_000 + i as i64,
            name,
            kind: ObjectKind::Table,
            of_table: None,
        })
        .collect()
}

async fn check_live_ddl_resolution(ddl: &[Ddl]) {
    let statements = live_ddl_statements(ddl);
    let objects = live_table_registry(&statements);
    let (_dir, db) = registry_fixture().await;
    let statements: Vec<_> = statements
        .into_iter()
        .map(|(row, stmt)| (row.sql.clone(), stmt))
        .collect();
    db.write(move |conn| {
        let statements = statements.clone();
        let objects = objects.clone();
        Box::pin(async move {
            for (source, stmt) in statements {
                let name = match &stmt {
                    Stmt::CreateTable { tbl_name, .. } => &tbl_name.name,
                    Stmt::CreateIndex { idx_name, .. } => &idx_name.name,
                    Stmt::CreateTrigger { trigger_name, .. } => &trigger_name.name,
                    _ => panic!("unexpected live DDL: {source}"),
                };
                let refusal = live_ddl_refusal(name.as_str());
                let snapshot = objects
                    .iter()
                    .filter(|object| !object.name.eq_ignore_ascii_case(name.as_str()))
                    .cloned()
                    .collect::<Vec<_>>();
                let prepared = ddl::prepare(conn, stmt, "live-corpus-owner", &snapshot).await;
                if let Some(reason) = refusal {
                    let error = prepared
                        .err()
                        .unwrap_or_else(|| panic!("expected refusal: {source}"));
                    assert!(error.to_string().contains(reason), "{source}\n{error}");
                } else {
                    let prepared = prepared
                        .unwrap_or_else(|error| panic!("{source}\n{error}"))
                        .expect("creating a fresh corpus object must produce SQL");
                    assert!(prepared.sql.contains("thread_obj_"), "{source}");
                }
            }
            Ok(())
        })
    })
    .await
    .unwrap();
}

fn live_ddl_refusal(name: &str) -> Option<&'static str> {
    if Starter::from_logical(name).is_some()
        || name.starts_with("_cairn_")
        || name == "cairn_schema_migrations"
    {
        Some("app-contract schema")
    } else if name.starts_with("__turso") || name.starts_with("sqlite_") {
        Some("reserved for internal use")
    } else {
        None
    }
}

async fn registry_fixture() -> (tempfile::TempDir, LocalDb) {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open_lineage(dir.path().join("corpus.db"), &[])
        .await
        .unwrap();
    db.execute_script(
        "CREATE TABLE thread_objects (
            n INTEGER PRIMARY KEY, thread_id TEXT, name TEXT, kind TEXT, of_table INTEGER
        )",
    )
    .await
    .unwrap();
    (dir, db)
}

#[tokio::test]
async fn thread_db_test_sql_round_trips() {
    let examples: Vec<SqlExample> = serde_json::from_str(include_str!("test_sql.json")).unwrap();
    assert_eq!(examples.len(), 140);
    assert_round_trips(
        examples
            .iter()
            .map(|example| (example.source.as_str(), example.sql.as_str())),
    );
    let commands: Vec<_> = examples
        .into_iter()
        .enumerate()
        .flat_map(|(row, example)| {
            parse(&example.sql)
                .unwrap()
                .into_iter()
                .enumerate()
                .map(move |(offset, cmd)| (row + 1, offset + 1, example.source.clone(), cmd))
        })
        .collect();
    assert_eq!(commands.len(), 165);

    // These fixtures use the tables defined by earlier test setup, not app
    // relations. Include the legacy rename targets that the file-store tests
    // acquire during migration.
    let objects: Vec<_> = commands
        .iter()
        .filter_map(|(_, _, _, command)| match command {
            Cmd::Stmt(Stmt::CreateTable { tbl_name, .. })
                if live_ddl_refusal(tbl_name.name.as_str()).is_none() =>
            {
                Some(tbl_name.name.as_str().to_ascii_lowercase())
            }
            _ => None,
        })
        .chain(["headlines_own".into(), "journal_own_2".into()])
        .collect::<BTreeSet<_>>()
        .into_iter()
        .enumerate()
        .map(|(i, name)| Object {
            n: 10_000 + i as i64,
            name,
            kind: ObjectKind::Table,
            of_table: None,
        })
        .collect();

    let (_dir, db) = registry_fixture().await;
    db.write(move |conn| {
        let commands = commands.clone();
        let objects = objects.clone();
        Box::pin(async move {
            let tenant = "test-corpus-owner";
            let mut failures = Vec::new();
            for (row, offset, source, command) in commands {
                let source_slots = parameter_count(&checked_output(&command).unwrap());
                let Cmd::Stmt(stmt) = command else {
                    panic!("non-statement test corpus command at {source}");
                };
                let expected = test_corpus_refusal(row, offset);
                let result = if is_ddl(&stmt) {
                    let created = match &stmt {
                        Stmt::CreateTable { tbl_name, .. } => Some(tbl_name.name.as_str()),
                        _ => None,
                    };
                    let snapshot = objects
                        .iter()
                        .filter(|object| {
                            !created.is_some_and(|name| object.name.eq_ignore_ascii_case(name))
                        })
                        .cloned()
                        .collect::<Vec<_>>();
                    ddl::prepare(conn, stmt, tenant, &snapshot)
                        .await
                        .map_err(|error| error.to_string())
                        .and_then(|ddl| {
                            ddl.map(|_| ())
                                .ok_or_else(|| "expected checked schema SQL".to_owned())
                        })
                } else if let Stmt::Pragma { name, body } = &stmt {
                    pragma_argument(name, body.as_ref())
                        .and_then(|arg| {
                            pragma_by_name(name.name.as_str(), arg.as_deref()).map(|_| ())
                        })
                        .map_err(|error| error.to_string())
                } else {
                    let sources = CatalogSources {
                        schema: Some(catalog::empty_schema_projection()?),
                        ..CatalogSources::default()
                    };
                    let resolver = Resolver {
                        tenant,
                        objects: &objects,
                        catalog: Some(&sources),
                        missing_catalog: None,
                        reverse: false,
                        persistent: false,
                    };
                    checked_regular(stmt, &resolver, source_slots)
                };
                match (expected, result) {
                    (None, Ok(())) => {}
                    (Some(reason), Err(error)) if error.contains(reason) => {}
                    (expected, result) => failures.push(format!(
                        "{source} ({row}.{offset}): expected {expected:?}, got {result:?}"
                    )),
                }
            }
            assert!(failures.is_empty(), "{}", failures.join("\n"));
            Ok(())
        })
    })
    .await
    .unwrap();
}

// These source fixtures include app-only setup, old file-store schema, and
// explicit refusal cases. Expect a specific admission failure, never a printer
// or verifier failure. Within mixed examples, count each command separately.
fn test_corpus_refusal(row: usize, offset: usize) -> Option<&'static str> {
    match (row, offset) {
        (1, 1) => Some("no such table: projects"),
        (1, 2) => Some("no such table: issues"),
        (1, 3) => Some("no such table: executions"),
        (1, 4) | (6, 1) => Some("no such table: jobs"),
        (1, 5) | (6, 2) => Some("no such table: runs"),
        (16, _) => Some("no such table: attention_pushes"),
        (28, _) => Some("no such table: messages"),
        (46, _) => Some("no such table: headline_read_cursors"),
        (92, _) => Some("no such table: cairn_schema_migrations"),
        (93 | 94, _) => Some("no such table: _cairn_arc_imports"),
        (10, 2) => Some("no such table: missing"),
        (19, 2) => Some("no such table: missing_table"),
        (21, 1 | 3) => Some("unsupported thread SQL write"),
        (40, _) => Some("no such column: body"),
        (42, _) => Some("no such table: jornal"),
        (44 | 45 | 61..=64 | 68..=77 | 88 | 139, _) => Some("app-contract schema"),
        (57 | 58, _) => Some("ATTACH and DETACH"),
        (59, _) => Some("VACUUM is not permitted"),
        (60, _) => Some("only read-only schema PRAGMAs"),
        (65..=67 | 105, _) => Some("no such table: _cairn_open_questions"),
        (85 | 86 | 90 | 91, _) => Some("no such table: _cairn_rulings"),
        (87, _) => Some("no such table: _CAIRN_RULINGS"),
        (83, _) => Some("a stored trigger runs inside the SQL engine"),
        (106, 1 | 2) | (113, 1) => Some("app-contract schema"),
        (107, _) => Some("no such column: at"),
        (114, 1) => Some("no such column: link"),
        _ => None,
    }
}
