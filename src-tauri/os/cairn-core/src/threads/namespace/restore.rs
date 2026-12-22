use std::collections::BTreeMap;

use cairn_core_base::storage::RowExt;
use cairn_db::storage::reclaim::{raise_sequence_sql, RowAddress};
use sha2::{Digest, Sha256};
use turso_ast::{Name, QualifiedName};

use super::*;

#[derive(Clone, Debug)]
pub(in crate::threads) struct ObjectSource {
    pub(in crate::threads) object: Object,
    pub(in crate::threads) thread: String,
    pub(in crate::threads) logical: Stmt,
    pub(in crate::threads) rows: Option<TableRows>,
}

#[derive(Clone, Debug)]
pub(in crate::threads) struct TableRows {
    pub(in crate::threads) columns: Vec<String>,
    pub(in crate::threads) rows: Vec<(i64, Vec<Value>)>,
    pub(in crate::threads) sequence: Option<i64>,
}

fn bad(what: impl std::fmt::Display) -> DbError {
    DbError::internal(format!("thread objects cannot be restored: {what}"))
}

impl TableRows {
    pub(in crate::threads) fn digest(&self) -> String {
        fn field(hash: &mut Sha256, tag: u8, bytes: &[u8]) {
            hash.update([tag]);
            hash.update((bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        }
        let mut hash = Sha256::new();
        for column in &self.columns {
            field(&mut hash, b'c', column.as_bytes());
        }
        for (rowid, values) in &self.rows {
            field(&mut hash, b'r', &rowid.to_le_bytes());
            for value in values {
                match value {
                    Value::Null => field(&mut hash, b'n', &[]),
                    Value::Integer(value) => field(&mut hash, b'i', &value.to_le_bytes()),
                    Value::Real(value) => field(&mut hash, b'f', &value.to_bits().to_le_bytes()),
                    Value::Text(value) => field(&mut hash, b't', value.as_bytes()),
                    Value::Blob(value) => field(&mut hash, b'b', value),
                }
            }
        }
        format!("{:x}", hash.finalize())
    }
}

pub(in crate::threads) fn parse_object(sql: &str) -> DbResult<Stmt> {
    match catalog::parse_one(sql)? {
        Cmd::Stmt(stmt) => Ok(stmt),
        _ => Err(bad("schema is not a statement")),
    }
}

async fn table_shape(conn: &TrackedConnection, table: &str) -> DbResult<(Vec<String>, RowAddress)> {
    let mut found = conn
        .query(
            &format!("PRAGMA main.table_info({})", sql_identifier(table)),
            (),
        )
        .await?;
    let mut shape = Vec::new();
    while let Some(row) = found.next().await? {
        shape.push((
            row.text(1)?,
            row.opt_text(2)?.unwrap_or_default(),
            row.i64(5)?,
        ));
    }
    let address = RowAddress::of(&shape).ok_or_else(|| bad(format!("{table} has no rowid")))?;
    Ok((
        shape.into_iter().map(|(name, _, _)| name).collect(),
        address,
    ))
}

pub(in crate::threads) async fn read_table(
    conn: &TrackedConnection,
    table: &str,
) -> DbResult<TableRows> {
    let (columns, address) = table_shape(conn, table).await?;
    let listed: Vec<String> = columns.iter().map(|name| sql_identifier(name)).collect();
    let mut found = conn
        .query(
            &format!(
                "SELECT {address}, {} FROM main.{} ORDER BY {address}",
                listed.join(", "),
                sql_identifier(table),
                address = address.column,
            ),
            (),
        )
        .await?;
    let mut rows = Vec::new();
    while let Some(row) = found.next().await? {
        let mut values = row_values(&row)?;
        let Value::Integer(rowid) = values.remove(0) else {
            return Err(bad(format!("{table} has a row with no integer rowid")));
        };
        rows.push((rowid, values));
    }
    drop(found);
    Ok(TableRows {
        columns,
        rows,
        sequence: read_sequence(conn, table).await?,
    })
}

async fn read_sequence(conn: &TrackedConnection, table: &str) -> DbResult<Option<i64>> {
    let mut exists = conn
        .query(
            "SELECT 1 FROM main.sqlite_schema WHERE type = 'table' AND name = 'sqlite_sequence'",
            (),
        )
        .await?;
    if exists.next().await?.is_none() {
        return Ok(None);
    }
    drop(exists);
    let mut rows = conn
        .query(
            "SELECT seq FROM main.sqlite_sequence WHERE name = ?1",
            params![table],
        )
        .await?;
    rows.next().await?.map(|row| row.i64(0)).transpose()
}

fn placed(mut stmt: Stmt, object: &Object, objects: &[Object]) -> DbResult<Stmt> {
    let quoted = |object: &Object| Name::from_string(sql_identifier(&object.physical_name()));
    let header = QualifiedName::fullname(Name::exact("main".into()), quoted(object));
    let attached = || {
        objects
            .iter()
            .find(|owner| Some(owner.n) == object.of_table)
            .ok_or_else(|| bad(format!("{} is attached to no table", object.name)))
    };
    match &mut stmt {
        Stmt::CreateTable { tbl_name, .. } => *tbl_name = header,
        Stmt::CreateView { view_name, .. } => *view_name = header,
        Stmt::CreateIndex {
            idx_name, tbl_name, ..
        } => {
            *idx_name = header;
            *tbl_name = quoted(attached()?);
        }
        Stmt::CreateTrigger {
            trigger_name,
            tbl_name,
            ..
        } => {
            *trigger_name = header;
            *tbl_name = QualifiedName::single(quoted(attached()?));
        }
        _ => return Err(bad(format!("{} is not a schema object", object.name))),
    }
    Ok(stmt)
}

async fn insert_rows(conn: &TrackedConnection, object: &Object, rows: &TableRows) -> DbResult<()> {
    let table = object.physical_name();
    let (columns, address) = table_shape(conn, &table).await?;
    if columns != rows.columns {
        return Err(bad(format!("the columns of {} differ", object.name)));
    }
    let mut names: Vec<String> = columns.iter().map(|name| sql_identifier(name)).collect();
    if !address.alias {
        names.insert(0, address.column);
    }
    let sql = format!(
        "INSERT INTO main.{table}({}) VALUES ({})",
        names.join(", "),
        vec!["?"; names.len()].join(", ")
    );
    if !rows.rows.is_empty() {
        let mut insert = conn.prepare(&sql).await?;
        for (rowid, values) in &rows.rows {
            let mut values = values.clone();
            if !address.alias {
                values.insert(0, Value::Integer(*rowid));
            }
            insert.execute(values).await?;
        }
    }
    if let Some(sequence) = rows.sequence {
        let mut raised = conn
            .query(&raise_sequence_sql(&table, sequence), ())
            .await?;
        while raised.next().await?.is_some() {}
    }
    Ok(())
}

pub(in crate::threads) async fn restore_objects(
    conn: &TrackedConnection,
    sources: &[ObjectSource],
) -> DbResult<BTreeMap<i64, Object>> {
    conn.execute("PRAGMA defer_foreign_keys = ON", ()).await?;
    let mut restored: BTreeMap<i64, Object> = BTreeMap::new();
    let mut by_thread: BTreeMap<&str, Vec<Object>> = BTreeMap::new();
    for source in sources {
        let of_table = match source.object.of_table {
            Some(owner) => Some(
                restored
                    .get(&owner)
                    .ok_or_else(|| bad(format!("{} precedes its table", source.object.name)))?
                    .n,
            ),
            None => None,
        };
        let object = allocate_object(
            conn,
            &source.thread,
            &source.object.name,
            source.object.kind,
            of_table,
        )
        .await?;
        by_thread
            .entry(&source.thread)
            .or_default()
            .push(object.clone());
        restored.insert(source.object.n, object);
    }
    // WHY: triggers come after every row is loaded, or restoring a row would fire them.
    for stage in [
        ObjectKind::Table,
        ObjectKind::Index,
        ObjectKind::View,
        ObjectKind::Trigger,
    ] {
        if stage == ObjectKind::View {
            for source in sources {
                if let Some(rows) = &source.rows {
                    insert_rows(conn, &restored[&source.object.n], rows).await?;
                }
            }
        }
        for source in sources.iter().filter(|source| source.object.kind == stage) {
            let objects = &by_thread[source.thread.as_str()];
            let stmt = placed(source.logical.clone(), &restored[&source.object.n], objects)?;
            let sql = resolve::ddl::resolve_body(stmt, &source.thread, objects)?;
            conn.execute(&sql, ()).await?;
        }
    }
    Ok(restored)
}

fn canonical_default(text: &str) -> String {
    catalog::parse_one(&format!("SELECT {text}"))
        .and_then(|command| render_sql(&command))
        .unwrap_or_else(|_| text.to_owned())
}

pub(in crate::threads) async fn describe_objects(
    conn: &TrackedConnection,
    objects: &[Object],
    engine_name: fn(&Object) -> String,
) -> DbResult<Vec<String>> {
    let logical = |engine: &str| {
        objects
            .iter()
            .find(|object| engine_name(object).eq_ignore_ascii_case(engine))
            .map(|object| object.name.clone())
    };
    let mut lines = Vec::new();
    for object in objects {
        let name = &object.name;
        let engine = engine_name(object);
        let owner = objects
            .iter()
            .find(|owner| Some(owner.n) == object.of_table)
            .map_or("", |owner| owner.name.as_str());
        lines.push(format!("{} {name} on {owner}", object.kind.as_str()));
        if !matches!(object.kind, ObjectKind::Table | ObjectKind::View) {
            continue;
        }
        let mut columns = conn
            .query(
                "SELECT cid, name, type, \"notnull\", dflt_value, pk, hidden FROM pragma_table_xinfo(?1)",
                params![engine.as_str()],
            )
            .await?;
        while let Some(row) = columns.next().await? {
            let (cid, column) = (row.i64(0)?, row.text(1)?);
            // WHY: a view over a starter record reads a projection here and a table there, and the
            // engine types those columns differently.
            if object.kind == ObjectKind::View {
                lines.push(format!("{name} column {cid} {column}"));
                continue;
            }
            lines.push(format!(
                "{name} column {cid} {column} {} notnull={} default={:?} pk={} hidden={}",
                row.opt_text(2)?
                    .unwrap_or_default()
                    .replace(char::is_whitespace, ""),
                row.i64(3)?,
                row.opt_text(4)?.map(|text| canonical_default(&text)),
                row.i64(5)?,
                row.i64(6)?,
            ));
        }
        drop(columns);
        if object.kind == ObjectKind::View {
            continue;
        }
        let mut keys = conn
            .query(
                &format!("PRAGMA main.foreign_key_list({})", sql_identifier(&engine)),
                (),
            )
            .await?;
        while let Some(row) = keys.next().await? {
            let parent = row.text(2)?;
            lines.push(format!(
                "{name} key {}.{} {} -> {}({:?}) {} {}",
                row.i64(0)?,
                row.i64(1)?,
                row.text(3)?,
                logical(&parent).unwrap_or(parent),
                row.opt_text(4)?,
                row.text(5)?,
                row.text(6)?,
            ));
        }
        drop(keys);
        let mut indexes = conn
            .query(
                &format!("PRAGMA main.index_list({})", sql_identifier(&engine)),
                (),
            )
            .await?;
        let mut listed = Vec::new();
        while let Some(row) = indexes.next().await? {
            listed.push((row.text(1)?, row.i64(2)?, row.text(3)?, row.i64(4)?));
        }
        drop(indexes);
        for (index, unique, origin, partial) in listed {
            let shown = match catalog::autoindex_suffix(&index, &engine) {
                Some(suffix) => format!("sqlite_autoindex_{name}_{suffix}"),
                None => logical(&index)
                    .ok_or_else(|| bad(format!("{index} on {name} is not one of its indexes")))?,
            };
            let mut found = conn
                .query(
                    &format!("PRAGMA main.index_info({})", sql_identifier(&index)),
                    (),
                )
                .await?;
            let mut terms = Vec::new();
            while let Some(row) = found.next().await? {
                terms.push(row.opt_text(2)?.unwrap_or_else(|| "expression".to_owned()));
            }
            lines.push(format!(
                "{name} index {shown} unique={unique} origin={origin} partial={partial} ({})",
                terms.join(", ")
            ));
        }
    }
    lines.sort();
    Ok(lines)
}
