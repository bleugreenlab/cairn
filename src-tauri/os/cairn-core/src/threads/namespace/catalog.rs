//! Logical catalog snapshots. Call only on the trusted transaction that loaded
//! the owned object registry. The returned query contains data, not engine
//! catalog references or executable schema SQL.

use cairn_db::storage::{DbError, DbResult, TrackedConnection};
use cairn_db::turso::{params, Value};
use turso_ast::{
    As, Cmd, CompoundOperator, CompoundSelect, Expr, Literal, Name, OneSelect, ResultColumn,
    Select, SelectBody, Stmt, UnaryOperator,
};
use turso_parser::parser::Parser;

use super::{render_sql, Object, ObjectKind, Starter};
use cairn_core_base::threads::db_schema::{
    GRANT_WRITES, HEADLINES, HEADLINE_RETIRE, THREAD_MIGRATIONS, THREAD_RECORD,
};

const SCHEMA: &[&str] = &["type", "name", "tbl_name", "rootpage", "sql"];
const SEQUENCE: &[&str] = &["name", "seq"];
const TABLE_LIST: &[&str] = &["schema", "name", "type", "ncol", "wr", "strict"];
const TABLE_INFO: &[&str] = &["cid", "name", "type", "notnull", "dflt_value", "pk"];
const INDEX_LIST: &[&str] = &["seq", "name", "unique", "origin", "partial"];
const INDEX_INFO: &[&str] = &["seqno", "cid", "name"];

type Rows = Vec<Vec<Value>>;

fn invalid() -> DbError {
    DbError::internal("inconsistent thread namespace catalog")
}

fn text(value: impl Into<String>) -> Value {
    Value::Text(value.into())
}

fn literal(value: Value) -> DbResult<Expr> {
    let value = match value {
        Value::Null => Literal::Null,
        Value::Integer(n) if n < 0 => {
            return Ok(Expr::Unary(
                UnaryOperator::Negative,
                Box::new(Expr::Literal(Literal::Numeric(
                    n.unsigned_abs().to_string(),
                ))),
            ));
        }
        Value::Integer(n) => Literal::Numeric(n.to_string()),
        // AST string literals include their SQL delimiters.
        Value::Text(s) if !s.contains('\0') => {
            Literal::String(format!("'{}'", s.replace('\'', "''")))
        }
        _ => return Err(invalid()),
    };
    Ok(Expr::Literal(value))
}

#[cfg(test)]
pub(super) fn empty_schema_projection() -> DbResult<Select> {
    project(SCHEMA, Vec::new())
}

fn project(columns: &[&str], rows: Rows) -> DbResult<Select> {
    let rows = rows
        .into_iter()
        .map(|row| {
            if row.len() != columns.len() {
                return Err(invalid());
            }
            row.into_iter().map(|v| literal(v).map(Box::new)).collect()
        })
        .collect::<DbResult<Vec<_>>>()?;
    Ok(Select {
        with: None,
        body: SelectBody {
            // A zero-row header gives even empty results their legacy names.
            // A single VALUES branch avoids the SQL compound-arm limit.
            select: OneSelect::Select {
                distinctness: None,
                columns: columns
                    .iter()
                    .map(|name| {
                        ResultColumn::Expr(
                            Box::new(Expr::Literal(Literal::Null)),
                            Some(As::As(Name::from_string(format!("\"{name}\"")))),
                        )
                    })
                    .collect(),
                from: None,
                where_clause: Some(Box::new(Expr::Literal(Literal::Numeric("0".into())))),
                group_by: None,
                window_clause: vec![],
            },
            compounds: if rows.is_empty() {
                vec![]
            } else {
                vec![CompoundSelect {
                    operator: CompoundOperator::UnionAll,
                    select: OneSelect::Values(rows),
                }]
            },
        },
        order_by: vec![],
        limit: None,
    })
}

fn parse_one(sql: &str) -> DbResult<Cmd> {
    let mut parser = Parser::new(sql.as_bytes());
    let cmd = parser
        .next_cmd()
        .map_err(|_| invalid())?
        .ok_or_else(invalid)?;
    if parser.next_cmd().map_err(|_| invalid())?.is_some() {
        return Err(invalid());
    }
    Ok(cmd)
}

struct StarterEntry {
    kind: ObjectKind,
    name: String,
    table: Starter,
    cmd: Cmd,
}

fn starter_entries() -> DbResult<Vec<StarterEntry>> {
    // The legacy migrations define the logical DDL. Never reverse-print the
    // shared starter triggers: their predicates refer to the app database.
    let mut entries: Vec<StarterEntry> = Vec::new();
    for migration in THREAD_MIGRATIONS.iter().filter(|migration| {
        [THREAD_RECORD, HEADLINES, GRANT_WRITES, HEADLINE_RETIRE].contains(&migration.version())
    }) {
        let mut parser = Parser::new(migration.sql().as_bytes());
        while let Some(cmd) = parser.next_cmd().map_err(|_| invalid())? {
            let (kind, name, table) = match &cmd {
                Cmd::Stmt(Stmt::CreateTable { tbl_name, .. }) => {
                    (ObjectKind::Table, &tbl_name.name, &tbl_name.name)
                }
                Cmd::Stmt(Stmt::CreateIndex {
                    idx_name, tbl_name, ..
                }) => (ObjectKind::Index, &idx_name.name, tbl_name),
                Cmd::Stmt(Stmt::CreateTrigger {
                    trigger_name,
                    tbl_name,
                    ..
                }) => (ObjectKind::Trigger, &trigger_name.name, &tbl_name.name),
                Cmd::Stmt(Stmt::DropTrigger { trigger_name, .. }) => {
                    entries.retain(|entry| {
                        !entry.name.eq_ignore_ascii_case(trigger_name.name.as_str())
                    });
                    continue;
                }
                _ => continue,
            };
            let table = Starter::from_logical(table.as_str()).ok_or_else(invalid)?;
            entries.push(StarterEntry {
                kind,
                name: name.as_str().into(),
                table,
                cmd,
            });
        }
    }
    Ok(entries)
}

fn schema_row(kind: ObjectKind, name: &str, table: &str, sql: Option<String>) -> Vec<Value> {
    // rootpage is an address in the shared database, not a logical identity.
    // This projection has no backing pages of its own.
    vec![
        text(kind.as_str()),
        text(name),
        text(table),
        Value::Integer(0),
        sql.map_or(Value::Null, text),
    ]
}

fn owner<'a>(object: &Object, objects: &'a [Object]) -> DbResult<&'a Object> {
    objects
        .iter()
        .find(|table| {
            Some(table.n) == object.of_table
                && (table.kind == ObjectKind::Table
                    || (object.kind == ObjectKind::Trigger && table.kind == ObjectKind::View))
        })
        .ok_or_else(invalid)
}

/// `render` reverses identifiers by role on an already parsed, single DDL
/// statement. A missing registry reference is an error, not a reason to print
/// the physical identifier or to rewrite a coincidentally matching alias.
pub(super) async fn schema(
    conn: &TrackedConnection,
    objects: &[Object],
    render: &(impl Fn(&Object, Cmd) -> DbResult<Cmd> + Sync),
) -> DbResult<Select> {
    let mut out: Rows = starter_entries()?
        .into_iter()
        .map(|entry| {
            Ok(schema_row(
                entry.kind,
                &entry.name,
                entry.table.logical(),
                Some(ddl_text(&entry.cmd)?),
            ))
        })
        .collect::<DbResult<_>>()?;
    for object in objects {
        let table = match object.kind {
            ObjectKind::Index | ObjectKind::Trigger => owner(object, objects)?,
            _ => object,
        };
        let mut rows = conn
            .query(
                "SELECT tbl_name, sql FROM main.sqlite_schema WHERE name = ?1 AND type = ?2",
                params![object.physical_name(), object.kind.as_str()],
            )
            .await?;
        let row = rows.next().await?.ok_or_else(invalid)?;
        if row.get::<String>(0)? != table.physical_name() {
            return Err(invalid());
        }
        let sql: String = row.get::<Option<String>>(1)?.ok_or_else(invalid)?;
        if rows.next().await?.is_some() {
            return Err(invalid());
        }
        drop(rows);
        let cmd = render(object, parse_one(&sql)?)?;
        check_rendered_header(&cmd, object, table)?;
        let sql = ddl_text(&cmd)?;
        out.push(schema_row(
            object.kind,
            &object.name,
            &table.name,
            Some(sql),
        ));
        if object.kind == ObjectKind::Table {
            for index in indexes(conn, Table::Owned(object), objects).await? {
                if index.implicit {
                    out.push(schema_row(
                        ObjectKind::Index,
                        &index.logical,
                        &object.name,
                        None,
                    ));
                }
            }
        }
    }
    project(SCHEMA, out)
}

fn check_rendered_header(cmd: &Cmd, object: &Object, table: &Object) -> DbResult<()> {
    let (kind, name, attached_to) = match cmd {
        Cmd::Stmt(Stmt::CreateTable { tbl_name, .. }) => (ObjectKind::Table, tbl_name, None),
        Cmd::Stmt(Stmt::CreateView { view_name, .. }) => (ObjectKind::View, view_name, None),
        Cmd::Stmt(Stmt::CreateIndex {
            idx_name, tbl_name, ..
        }) => (ObjectKind::Index, idx_name, Some(tbl_name.as_str())),
        Cmd::Stmt(Stmt::CreateTrigger {
            trigger_name,
            tbl_name,
            ..
        }) => (
            ObjectKind::Trigger,
            trigger_name,
            Some(tbl_name.name.as_str()),
        ),
        _ => return Err(invalid()),
    };
    if kind != object.kind
        || name.name.as_str() != object.name
        || attached_to.is_some_and(|name| name != table.name)
    {
        return Err(invalid());
    }
    Ok(())
}

fn ddl_text(cmd: &Cmd) -> DbResult<String> {
    Ok(render_sql(cmd)?.trim_end().trim_end_matches(';').into())
}

pub(super) async fn sequence(conn: &TrackedConnection, objects: &[Object]) -> DbResult<Select> {
    let mut out = Vec::new();
    let mut exists = conn
        .query(
            "SELECT 1 FROM main.sqlite_schema WHERE type = 'table' AND name = 'sqlite_sequence'",
            (),
        )
        .await?;
    let has_sequence = exists.next().await?.is_some();
    drop(exists);
    if has_sequence {
        for table in objects
            .iter()
            .filter(|object| object.kind == ObjectKind::Table)
        {
            // Turso mirrors its MVCC AUTOINCREMENT watermark here. Neither
            // MAX(id), the registry allocator, nor the backing table is the
            // SQLite compatibility surface.
            let mut rows = conn
                .query(
                    "SELECT seq FROM main.sqlite_sequence WHERE name = ?1",
                    params![table.physical_name()],
                )
                .await?;
            while let Some(row) = rows.next().await? {
                out.push(vec![text(&table.name), Value::Integer(row.get(0)?)]);
            }
        }
    }
    project(SEQUENCE, out)
}

pub(super) enum ReadPragma<'a> {
    TableList(Option<&'a str>),
    TableInfo(&'a str),
    IndexList(&'a str),
    IndexInfo(&'a str),
}

#[derive(Clone, Copy)]
enum Table<'a> {
    Starter(Starter),
    Owned(&'a Object),
}

impl<'a> Table<'a> {
    fn logical(self) -> &'a str {
        match self {
            Self::Starter(starter) => starter.logical(),
            Self::Owned(object) => &object.name,
        }
    }

    fn physical(self) -> String {
        match self {
            Self::Starter(starter) => starter.physical().into(),
            Self::Owned(object) => object.physical_name(),
        }
    }
}

fn table<'a>(name: &str, objects: &'a [Object]) -> Option<Table<'a>> {
    if let Some(starter) = Starter::from_logical(name) {
        return Some(Table::Starter(starter));
    }
    objects
        .iter()
        .find(|object| {
            matches!(object.kind, ObjectKind::Table | ObjectKind::View)
                && object.name.eq_ignore_ascii_case(name)
        })
        .map(Table::Owned)
}

#[derive(Clone, Copy)]
enum EnginePragma {
    TableList,
    TableInfo,
    IndexList,
    IndexInfo,
}

async fn engine_shape(
    conn: &TrackedConnection,
    pragma: EnginePragma,
    physical: &str,
) -> DbResult<Rows> {
    let (name, columns) = match pragma {
        EnginePragma::TableList => ("table_list", TABLE_LIST),
        EnginePragma::TableInfo => ("table_info", TABLE_INFO),
        EnginePragma::IndexList => ("index_list", INDEX_LIST),
        EnginePragma::IndexInfo => ("index_info", INDEX_INFO),
    };
    // Direct PRAGMA has no bind slot in this position. Only a registry-derived
    // or starter physical name (including an engine-derived index) reaches it.
    let ident = physical.replace('"', "\"\"");
    let mut rows = conn
        .query(format!("PRAGMA main.{name}(\"{ident}\")"), ())
        .await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(
            (0..columns.len())
                .map(|idx| row.get_value(idx))
                .collect::<Result<_, _>>()?,
        );
    }
    Ok(out)
}

struct Index {
    logical: String,
    physical: String,
    implicit: bool,
    row: Vec<Value>,
}

fn autoindex_suffix<'a>(index: &'a str, table: &str) -> Option<&'a str> {
    let suffix = index
        .strip_prefix("sqlite_autoindex_")?
        .strip_prefix(table)?
        .strip_prefix('_')?;
    (!suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit())).then_some(suffix)
}

async fn indexes(
    conn: &TrackedConnection,
    table: Table<'_>,
    objects: &[Object],
) -> DbResult<Vec<Index>> {
    let table_physical = table.physical();
    let starter_indexes = if matches!(table, Table::Starter(_)) {
        starter_entries()?
    } else {
        vec![]
    };
    let mut out = Vec::new();
    for mut row in engine_shape(conn, EnginePragma::IndexList, &table_physical).await? {
        let Value::Text(physical) = &row[1] else {
            return Err(invalid());
        };
        let Value::Text(origin) = &row[3] else {
            return Err(invalid());
        };
        let (logical, implicit) = match table {
            Table::Starter(starter) => {
                if autoindex_suffix(physical, &table_physical).is_some() {
                    continue; // The shared composite key does not exist logically.
                }
                let Some(entry) = starter_indexes.iter().find(|entry| {
                    entry.kind == ObjectKind::Index
                        && entry.table == starter
                        && entry.name == *physical
                }) else {
                    continue;
                }; // Not part of the public starter schema.
                (entry.name.clone(), false)
            }
            Table::Owned(table) => {
                if let Some(suffix) = autoindex_suffix(physical, &table_physical) {
                    if !matches!(origin.as_str(), "pk" | "u") {
                        return Err(invalid());
                    }
                    (format!("sqlite_autoindex_{}_{suffix}", table.name), true)
                } else {
                    let object = objects
                        .iter()
                        .find(|object| {
                            object.kind == ObjectKind::Index
                                && object.of_table == Some(table.n)
                                && object.physical_name() == *physical
                        })
                        .ok_or_else(invalid)?;
                    (object.name.clone(), false)
                }
            }
        };
        let physical = physical.clone();
        row[0] = Value::Integer(i64::try_from(out.len()).map_err(|_| invalid())?);
        row[1] = text(&logical);
        out.push(Index {
            logical,
            physical,
            implicit,
            row,
        });
    }
    if let Table::Owned(table) = table {
        let expected = objects
            .iter()
            .filter(|object| object.kind == ObjectKind::Index && object.of_table == Some(table.n))
            .count();
        if out.iter().filter(|index| !index.implicit).count() != expected {
            return Err(invalid());
        }
    }
    Ok(out)
}

pub(super) async fn pragma(
    conn: &TrackedConnection,
    objects: &[Object],
    pragma: ReadPragma<'_>,
) -> DbResult<Select> {
    let (columns, rows) = match pragma {
        ReadPragma::TableList(name) => {
            let tables = if let Some(name) = name {
                table(name, objects).into_iter().collect::<Vec<_>>()
            } else {
                Starter::ALL
                    .into_iter()
                    .map(Table::Starter)
                    .chain(
                        objects
                            .iter()
                            .filter(|object| {
                                matches!(object.kind, ObjectKind::Table | ObjectKind::View)
                            })
                            .map(Table::Owned),
                    )
                    .collect()
            };
            let mut out = Vec::new();
            for table in tables {
                let mut rows =
                    engine_shape(conn, EnginePragma::TableList, &table.physical()).await?;
                let [row] = rows.as_mut_slice() else {
                    return Err(invalid());
                };
                row[0] = text("main");
                row[1] = text(table.logical());
                if let Table::Starter(starter) = table {
                    row[3] = Value::Integer(
                        i64::try_from(starter.columns().len()).map_err(|_| invalid())?,
                    );
                    row[4] = Value::Integer(0);
                    row[5] = Value::Integer(0);
                }
                out.append(&mut rows);
            }
            (TABLE_LIST, out)
        }
        ReadPragma::TableInfo(name) => {
            let mut rows = Vec::new();
            if let Some(table) = table(name, objects) {
                rows = engine_shape(conn, EnginePragma::TableInfo, &table.physical()).await?;
                if rows.is_empty() {
                    return Err(invalid());
                }
                if let Table::Starter(starter) = table {
                    let physical = rows;
                    rows =
                        starter
                            .columns()
                            .iter()
                            .enumerate()
                            .map(|(cid, name)| {
                                let mut row = physical.iter().find(|row| {
                            matches!(&row[1], Value::Text(actual) if actual == name)
                        }).ok_or_else(invalid)?.clone();
                                row[0] = Value::Integer(i64::try_from(cid).map_err(|_| invalid())?);
                                // INTEGER PRIMARY KEY aliases rowid in the legacy shape.
                                if *name == "id" {
                                    row[3] = Value::Integer(0);
                                    row[5] = Value::Integer(1);
                                }
                                Ok(row)
                            })
                            .collect::<DbResult<_>>()?;
                }
            }
            (TABLE_INFO, rows)
        }
        ReadPragma::IndexList(name) => {
            let rows = match table(name, objects) {
                Some(table) => indexes(conn, table, objects)
                    .await?
                    .into_iter()
                    .map(|index| index.row)
                    .collect(),
                None => vec![],
            };
            (INDEX_LIST, rows)
        }
        ReadPragma::IndexInfo(name) => (INDEX_INFO, index_info(conn, objects, name).await?),
    };
    project(columns, rows)
}

async fn index_info(conn: &TrackedConnection, objects: &[Object], name: &str) -> DbResult<Rows> {
    let mut table = None;
    for entry in starter_entries()? {
        if entry.kind == ObjectKind::Index && entry.name.eq_ignore_ascii_case(name) {
            table = Some(Table::Starter(entry.table));
            break;
        }
    }
    if table.is_none() {
        if let Some(index) = objects.iter().find(|object| {
            object.kind == ObjectKind::Index && object.name.eq_ignore_ascii_case(name)
        }) {
            table = Some(Table::Owned(owner(index, objects)?));
        } else {
            let folded = name.to_ascii_lowercase();
            if let Some((table_name, suffix)) = folded
                .strip_prefix("sqlite_autoindex_")
                .and_then(|s| s.rsplit_once('_'))
            {
                if !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit()) {
                    table = self::table(table_name, objects);
                }
            }
        }
    }
    let Some(table) = table else {
        return Ok(vec![]);
    };
    let Some(index) = indexes(conn, table, objects)
        .await?
        .into_iter()
        .find(|index| index.logical.eq_ignore_ascii_case(name))
    else {
        return Ok(vec![]);
    };
    let mut rows = engine_shape(conn, EnginePragma::IndexInfo, &index.physical).await?;
    if let Table::Starter(starter) = table {
        // The physical indexes all lead on thread_id; the logical definitions
        // contain only legacy columns, with their original ordinals.
        rows.retain(|row| !matches!(&row[2], Value::Text(name) if name == "thread_id"));
        for (seq, row) in rows.iter_mut().enumerate() {
            let Value::Text(name) = &row[2] else {
                return Err(invalid());
            };
            let cid = starter
                .columns()
                .iter()
                .position(|column| column == name)
                .ok_or_else(invalid)?;
            row[0] = Value::Integer(i64::try_from(seq).map_err(|_| invalid())?);
            row[1] = Value::Integer(i64::try_from(cid).map_err(|_| invalid())?);
        }
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_db::storage::LocalDb;

    async fn execute_projection(conn: &TrackedConnection, select: Select) -> DbResult<Rows> {
        let cmd = Cmd::Stmt(Stmt::Select(select));
        let sql = ddl_text(&cmd)?;
        assert_eq!(parse_one(&sql)?, cmd);
        let Cmd::Stmt(Stmt::Select(select)) = cmd else {
            unreachable!()
        };
        let OneSelect::Select { columns, .. } = select.body.select else {
            unreachable!()
        };
        let names = columns
            .iter()
            .map(|column| match column {
                ResultColumn::Expr(_, Some(As::As(name))) => name.as_ident(),
                _ => unreachable!(),
            })
            .collect::<Vec<_>>()
            .join(", ");
        let mut rows = conn
            .query(format!("SELECT {names} FROM ({sql}) AS scoped"), ())
            .await?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await? {
            out.push(
                (0..columns.len())
                    .map(|idx| row.get_value(idx))
                    .collect::<Result<_, _>>()?,
            );
        }
        Ok(out)
    }

    #[tokio::test]
    async fn thread_catalog_uses_owned_engine_shape_and_legacy_starter_columns() -> DbResult<()> {
        let dir = tempfile::tempdir()?;
        let db = LocalDb::open(dir.path().join("catalog.db")).await?;
        db.execute_batch(
            "CREATE TABLE thread_obj_101(id INTEGER PRIMARY KEY AUTOINCREMENT, label TEXT UNIQUE);
             CREATE TABLE thread_obj_102(id INTEGER PRIMARY KEY AUTOINCREMENT, private TEXT);
             CREATE INDEX thread_obj_103 ON thread_obj_101(label) WHERE label IS NOT NULL;
             CREATE TABLE thread_journal(thread_id TEXT NOT NULL, id INTEGER NOT NULL,
                 ts TEXT, kind TEXT, note TEXT, refs TEXT, resolution TEXT, resolved_at TEXT,
                 PRIMARY KEY(thread_id, id));
             CREATE INDEX _cairn_journal_ts ON thread_journal(thread_id, ts);
             INSERT INTO thread_obj_101(id, label) VALUES (11, 'owned');
             INSERT INTO thread_obj_102(id, private) VALUES (99, 'foreign');
             DELETE FROM thread_obj_101;",
        )
        .await?;

        db.read(|conn| Box::pin(async move {
            let objects = [
                Object { n: 101, name: "Work's".into(), kind: ObjectKind::Table, of_table: None },
                Object { n: 103, name: "by label".into(), kind: ObjectKind::Index, of_table: Some(101) },
            ];
            let render = |object: &Object, _: Cmd| match object.kind {
                ObjectKind::Table => parse_one("CREATE TABLE \"Work's\"(id INTEGER PRIMARY KEY AUTOINCREMENT, label TEXT UNIQUE)"),
                ObjectKind::Index => parse_one("CREATE INDEX \"by label\" ON \"Work's\"(label) WHERE label IS NOT NULL"),
                _ => Err(invalid()),
            };
            assert!(schema(conn, &objects, &|_, cmd| Ok(cmd)).await.is_err());
            let rows = execute_projection(conn, schema(conn, &objects, &render).await?).await?;
            assert!(rows.iter().all(|row| row[3] == Value::Integer(0)));
            assert!(rows.iter().all(|row| !format!("{row:?}").contains("thread_obj_")));
            assert!(rows.iter().any(|row| row[1] == text("Work's")));
            assert!(rows.iter().any(|row| row[1] == text("by label") && row[2] == text("Work's")));
            assert!(rows.iter().any(|row| row[1] == text("sqlite_autoindex_Work's_1") && row[4] == Value::Null));
            let rows = execute_projection(conn, sequence(conn, &objects).await?).await?;
            assert_eq!(rows, vec![vec![text("Work's"), Value::Integer(11)]]);

            let inspect = |arg| pragma(conn, &objects, arg);
            let rows = execute_projection(conn, inspect(ReadPragma::TableList(Some("wOrK's"))).await?).await?;
            assert_eq!(rows, vec![vec![text("main"), text("Work's"), text("table"), Value::Integer(2), Value::Integer(0), Value::Integer(0)]]);
            let rows = execute_projection(conn, inspect(ReadPragma::TableInfo("Journal")).await?).await?;
            assert_eq!(rows.len(), 7);
            assert_eq!(rows[0], vec![Value::Integer(0), text("id"), text("INTEGER"), Value::Integer(0), Value::Null, Value::Integer(1)]);
            assert_eq!(rows[1][1], text("ts"));
            let rows = execute_projection(conn, inspect(ReadPragma::IndexList("Journal")).await?).await?;
            assert_eq!(rows, vec![vec![Value::Integer(0), text("_cairn_journal_ts"), Value::Integer(0), text("c"), Value::Integer(0)]]);
            let rows = execute_projection(conn, inspect(ReadPragma::IndexInfo("_cairn_journal_ts")).await?).await?;
            assert_eq!(rows, vec![vec![Value::Integer(0), Value::Integer(1), text("ts")]]);
            let rows = execute_projection(conn, inspect(ReadPragma::IndexInfo("sqlite_autoindex_WORK's_1")).await?).await?;
            assert_eq!(rows, vec![vec![Value::Integer(0), Value::Integer(1), text("label")]]);
            for arg in [ReadPragma::TableInfo("thread_obj_102"), ReadPragma::IndexInfo("thread_obj_103")] {
                assert!(execute_projection(conn, inspect(arg).await?).await?.is_empty());
            }
            Ok(())
        })).await
    }
}
