//! Expand a logical starter INSERT on the caller's write transaction.
use std::collections::HashMap;
use std::fmt::Write;

use cairn_db::storage::{DbError, DbResult, TrackedConnection};
use cairn_db::turso::Value;
use turso_ast::{Cmd, Expr, InsertBody, Literal, OneSelect, SelectTable, Stmt, Upsert};
use turso_parser::parser::Parser;

use super::resolve::expand_returning_star;
use super::verify::verify;
use super::{render_sql, rowid_name, sql_identifier, sql_text, Mode, Object, Starter};
use crate::resource_support::sql_policy::parameter_count;

#[derive(Debug, Default)]
pub(super) struct InsertResult {
    pub(super) changed: u64,
    pub(super) columns: Vec<String>,
    pub(super) rows: Vec<Vec<Value>>,
}

/// The resolver has scoped all expressions and kept the target logical. Its
/// parameter nodes retain their original SQLite slot numbers. The enclosing
/// transaction must propagate every error from this call, including errors
/// after an earlier generated INSERT succeeded.
pub(super) async fn execute(
    conn: &TrackedConnection,
    stmt: Stmt,
    tenant: &str,
    objects: &[Object],
    params: &[Value],
) -> DbResult<InsertResult> {
    let plan = prepare(stmt, tenant, objects, params.len())?;
    let data = if let Some(source) = plan.source {
        let bindings = &params[..parameter_count(&source)];
        let mut rows = conn.query(source.as_str(), bindings.to_vec()).await?;
        if rows.column_count() != plan.column_count {
            return Err(DbError::internal(format!(
                "{} values for {} columns",
                rows.column_count(),
                plan.column_count
            )));
        }
        let mut data = Vec::new();
        while let Some(row) = rows.next().await? {
            data.push(row_values(&row)?);
        }
        data
    } else {
        vec![Vec::new()]
    };

    // Prepare even when the source is empty so invalid RETURNING expressions
    // are never silently ignored.
    let mut result = InsertResult::default();
    let mut inserts = HashMap::new();
    for (mask, shape) in plan.shapes {
        let statement = conn.prepare(shape.sql.as_str()).await?;
        result.columns = statement.column_names();
        inserts.insert(mask, (statement, shape.provided));
    }
    for (i, row) in data.into_iter().enumerate() {
        let mask = plan.defaults.get(i).copied().unwrap_or(0);
        let (statement, provided) = inserts.get_mut(&mask).expect("prepared mask");
        let id = match plan.id.filter(|&i| mask & (1 << i) == 0).map(|i| &row[i]) {
            None | Some(Value::Null) => {
                allocate_id(conn, &plan.projection, tenant, objects).await?
            }
            Some(value) => integer_id(value)?,
        };
        // Generated row values start after the original parameter slots, so
        // the checked SQL (including nested implicit labels) is not rewritten.
        let mut values = params.to_vec();
        values.push(Value::Integer(id));
        values.extend(provided.iter().map(|&i| row[i].clone()));
        if result.columns.is_empty() {
            result.changed += statement.execute(values).await?;
        } else {
            let mut returning = statement.query(values).await?;
            while let Some(row) = returning.next().await? {
                result.rows.push(row_values(&row)?);
                result.changed += 1;
            }
        }
    }
    Ok(result)
}

pub(super) struct InsertPlan {
    source: Option<String>,
    defaults: Vec<u64>,
    shapes: HashMap<u64, InsertShape>,
    projection: String,
    column_count: usize,
    id: Option<usize>,
}

struct InsertShape {
    sql: String,
    provided: Vec<usize>,
}

/// Render and verify all generated statements before handing any to the engine.
pub(super) fn prepare(
    stmt: Stmt,
    tenant: &str,
    objects: &[Object],
    source_slots: usize,
) -> DbResult<InsertPlan> {
    let Stmt::Insert {
        with,
        tbl_name,
        columns,
        body,
        mut returning,
        or_conflict,
        overriding_system_value: false,
    } = stmt
    else {
        return Err(DbError::internal("expected a logical starter INSERT"));
    };
    let starter = Starter::from_logical(tbl_name.name.as_str())
        .filter(|s| s.writable())
        .ok_or_else(|| DbError::internal("not a writable starter table"))?;
    let alias = tbl_name.alias.as_ref().unwrap_or(&tbl_name.name).as_str();
    let (select, mut upsert) = match body {
        InsertBody::DefaultValues => (None, None),
        InsertBody::Select(select, upsert) => (Some(select), upsert),
    };
    let columns = if columns.is_empty() {
        if select.is_some() {
            starter.columns().to_vec()
        } else {
            Vec::new()
        }
    } else {
        let mut found = Vec::with_capacity(columns.len());
        for column in &columns {
            let column = column.as_str();
            let canonical = starter
                .columns()
                .iter()
                .copied()
                .find(|name| {
                    name.eq_ignore_ascii_case(column) || (*name == "id" && rowid_name(column))
                })
                .ok_or_else(|| DbError::internal(format!("unknown starter column: {column}")))?;
            if found.contains(&canonical) {
                return Err(DbError::internal(format!(
                    "duplicate starter column: {column}"
                )));
            }
            found.push(canonical);
        }
        found
    };
    if let Some(upsert) = &mut upsert {
        scope_conflicts(upsert)?;
    }

    let mut defaults = Vec::new();
    let source = if let Some(mut select) = select {
        // DEFAULT has no value in a standalone query. Materialize the other
        // cells in the one source, then omit each defaulted column on write.
        if let (true, OneSelect::Values(rows)) = (
            select.body.compounds.is_empty()
                && select.order_by.is_empty()
                && select.limit.is_none(),
            &mut select.body.select,
        ) {
            for row in rows {
                let mut mask = 0;
                for (i, cell) in row.iter_mut().enumerate().take(columns.len()) {
                    if matches!(**cell, Expr::Default) {
                        mask |= 1_u64 << i;
                        **cell = Expr::Literal(Literal::Null);
                    }
                }
                defaults.push(mask);
            }
        }
        if with.is_some() && select.with.is_some() {
            let Stmt::Select(mut wrapper) =
                generated_template("SELECT * FROM (SELECT 1) AS _insert_source")?
            else {
                unreachable!("static SELECT template");
            };
            let OneSelect::Select {
                from: Some(from), ..
            } = &mut wrapper.body.select
            else {
                unreachable!("static SELECT source");
            };
            let SelectTable::Select { select: inner, .. } = from.select.as_mut() else {
                unreachable!("static subquery");
            };
            *inner = select;
            select = wrapper;
        }
        if with.is_some() {
            select.with = with.clone();
        }
        let source = render_sql(&Cmd::Stmt(Stmt::Select(select)))?;
        if parameter_count(&source) > source_slots {
            return Err(DbError::internal(
                "missing starter INSERT source parameters",
            ));
        }
        verify(&source, Mode::Read, tenant, objects)?;
        Some(source)
    } else {
        None
    };

    expand_returning_star(&mut returning, starter);
    let conflict = or_conflict
        .map(|policy| format!(" OR {policy}"))
        .unwrap_or_default();
    let projection = format!(
        "(SELECT {} FROM main.{} WHERE thread_id = {}) AS {}",
        starter
            .columns()
            .iter()
            .map(|c| sql_identifier(c))
            .collect::<Vec<_>>()
            .join(", "),
        sql_identifier(starter.physical()),
        sql_text(tenant),
        sql_identifier(starter.logical()),
    );
    let id = columns.iter().position(|&c| c == "id");
    let mut shapes = HashMap::new();
    for mask in defaults.iter().copied().chain(std::iter::once(0)) {
        if shapes.contains_key(&mask) {
            continue;
        }
        let provided: Vec<_> = columns
            .iter()
            .enumerate()
            .filter(|&(i, &name)| name != "id" && mask & (1 << i) == 0)
            .map(|(i, &name)| (i, name))
            .collect();
        let bind_count = 1 + provided.len();
        let mut insert = format!(
            "INSERT{conflict} INTO main.{} AS {} (thread_id, id",
            sql_identifier(starter.physical()),
            sql_identifier(alias)
        );
        for &(_, name) in &provided {
            write!(insert, ", {}", sql_identifier(name)).unwrap();
        }
        write!(
            insert,
            ") VALUES ({}, ?{}",
            sql_text(tenant),
            source_slots + 1
        )
        .unwrap();
        for slot in 2..=bind_count {
            write!(insert, ", ?{}", source_slots + slot).unwrap();
        }
        insert.push(')');
        let mut generated = generated_template(&insert)?;
        let Stmt::Insert {
            with: generated_with,
            body: InsertBody::Select(_, generated_upsert),
            returning: generated_returning,
            ..
        } = &mut generated
        else {
            unreachable!("generated VALUES INSERT");
        };
        *generated_with = with.clone();
        *generated_upsert = upsert.clone();
        *generated_returning = returning.clone();
        let insert = render_sql(&Cmd::Stmt(generated))?;
        verify(
            &insert,
            Mode::GeneratedInsert { source_slots },
            tenant,
            objects,
        )?;
        shapes.insert(
            mask,
            InsertShape {
                sql: insert,
                provided: provided.into_iter().map(|(i, _)| i).collect(),
            },
        );
    }

    Ok(InsertPlan {
        source,
        defaults,
        shapes,
        projection,
        column_count: columns.len(),
        id,
    })
}

fn generated_template(sql: &str) -> DbResult<Stmt> {
    match Parser::new(sql.as_bytes()).next_cmd() {
        Ok(Some(Cmd::Stmt(stmt))) => Ok(stmt),
        _ => Err(DbError::internal("invalid generated starter SQL template")),
    }
}

fn scope_conflicts(upsert: &mut Upsert) -> DbResult<()> {
    if let Some(index) = &mut upsert.index {
        let [target] = index.targets.as_mut_slice() else {
            return Err(DbError::internal("starter conflict target must be id"));
        };
        fn id_target(expr: &mut Expr) -> bool {
            match expr {
                Expr::Id(name) | Expr::Name(name)
                    if name.as_str().eq_ignore_ascii_case("id") || rowid_name(name.as_str()) =>
                {
                    *name = turso_ast::Name::exact("id".to_string());
                    true
                }
                Expr::Collate(inner, _) => id_target(inner),
                Expr::Parenthesized(inner) if inner.len() == 1 => id_target(&mut inner[0]),
                _ => false,
            }
        }
        if !id_target(&mut target.expr) {
            return Err(DbError::internal("starter conflict target must be id"));
        }
        index.targets.insert(
            0,
            turso_ast::SortedColumn {
                expr: Box::new(Expr::Id(turso_ast::Name::exact("thread_id".to_string()))),
                order: None,
                nulls: None,
            },
        );
    }
    if let Some(next) = &mut upsert.next {
        scope_conflicts(next)?;
    }
    Ok(())
}

fn row_values(row: &cairn_db::turso::Row) -> DbResult<Vec<Value>> {
    (0..row.column_count())
        .map(|i| Ok(row.get_value(i)?))
        .collect()
}

// Materialization discards SQLite's INTEGER PRIMARY KEY affinity. Restore it
// before binding the id into a composite key, which otherwise accepts non-integers.
fn integer_id(value: &Value) -> DbResult<i64> {
    fn from_real(real: f64) -> Option<i64> {
        let integer = real as i64;
        (integer != i64::MIN && integer != i64::MAX && integer as f64 == real).then_some(integer)
    }
    match value {
        Value::Integer(value) => Some(*value),
        Value::Real(value) => from_real(*value),
        Value::Text(value) => {
            let value = value.trim_ascii();
            value
                .parse()
                .ok()
                .or_else(|| value.parse().ok().and_then(from_real))
        }
        _ => None,
    }
    .ok_or_else(|| DbError::internal("datatype mismatch"))
}

async fn allocate_id(
    conn: &TrackedConnection,
    projection: &str,
    tenant: &str,
    objects: &[Object],
) -> DbResult<i64> {
    let sql = format!("SELECT MAX(id) FROM {projection}");
    let sql = verify(&sql, Mode::Read, tenant, objects)?;
    let mut rows = conn.query(sql.as_str(), ()).await?;
    let max: Option<i64> = rows
        .next()
        .await?
        .ok_or_else(|| DbError::internal("starter id allocation returned no row"))?
        .get(0)?;
    drop(rows);
    match max {
        None => return Ok(1),
        Some(max) if max < i64::MAX => return Ok(max + 1),
        _ => {}
    }
    // Like Turso's rowid allocator at INT64_MAX, probe the lower positive half
    // of the key space rather than overflowing or assuming the table is full.
    let sql = format!("SELECT 1 FROM {projection} WHERE id = ?1");
    let sql = verify(&sql, Mode::Read, tenant, objects)?;
    for _ in 0..100 {
        let candidate = (rand::random::<i64>() & (i64::MAX >> 1)) + 1;
        let mut rows = conn.query(sql.as_str(), [candidate]).await?;
        if rows.next().await?.is_none() {
            return Ok(candidate);
        }
    }
    Err(DbError::internal("database or disk is full"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_db::storage::LocalDb;

    async fn fixture() -> (tempfile::TempDir, LocalDb) {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_lineage(dir.path().join("starter.db"), &[])
            .await
            .unwrap();
        db.exclusive(|conn| {
            Box::pin(async move {
                conn.execute_batch(
                    "CREATE TABLE thread_intent (
                 thread_id TEXT NOT NULL,
                 id INTEGER NOT NULL CHECK(id = 1),
                 current_intent TEXT NOT NULL DEFAULT '',
                 working TEXT NOT NULL DEFAULT '',
                 updated_at TEXT,
                 PRIMARY KEY(thread_id,id)
             );
             CREATE TABLE thread_journal (
                 thread_id TEXT NOT NULL,
                 id INTEGER NOT NULL,
                 ts TEXT NOT NULL DEFAULT 'default timestamp',
                 kind TEXT NOT NULL,
                 note TEXT NOT NULL CHECK (length(note) > 0),
                 refs TEXT NOT NULL DEFAULT '[]',
                 resolution TEXT,
                 resolved_at TEXT,
                 PRIMARY KEY(thread_id,id)
             );
             INSERT INTO thread_journal(thread_id,id,kind,note) VALUES
                 ('other',1,'watch','other owner'), ('other',99,'watch','other max');",
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        (dir, db)
    }

    async fn run(db: &LocalDb, sql: &str, params: Vec<Value>) -> DbResult<InsertResult> {
        let Some(Ok(Cmd::Stmt(stmt))) = Parser::new(sql.as_bytes()).next() else {
            panic!("could not parse fixture statement: {sql}");
        };
        db.write(move |conn| {
            let stmt = stmt.clone();
            let params = params.clone();
            Box::pin(async move { execute(conn, stmt, "own'er", &[], &params).await })
        })
        .await
    }

    #[tokio::test]
    async fn materializes_scoped_select_and_binds_upsert_before_returning_legacy_rows() {
        let (_dir, db) = fixture().await;
        let defaults = run(&db, "INSERT INTO intent DEFAULT VALUES RETURNING *", vec![])
            .await
            .unwrap();
        assert_eq!(defaults.columns, Starter::Intent.columns());
        assert_eq!(
            defaults.rows[0],
            [
                Value::Integer(1),
                Value::Text(String::new()),
                Value::Text(String::new()),
                Value::Null
            ]
        );

        let inserted = run(
            &db,
            "INSERT INTO journal(id,kind,note,ts) VALUES
            (-3,'watch',?2,DEFAULT),(NULL,'watch','negative successor','explicit timestamp'),
            (0,'watch','zero',DEFAULT),(NULL,'watch','positive successor',DEFAULT)
            RETURNING *",
            vec![Value::Null, Value::Text("don't interpolate '?7'".into())],
        )
        .await
        .unwrap();
        assert_eq!(inserted.columns, Starter::Journal.columns());
        assert_eq!(inserted.changed, 4);
        assert_eq!(
            inserted
                .rows
                .iter()
                .map(|row| row[0].clone())
                .collect::<Vec<_>>(),
            [
                Value::Integer(-3),
                Value::Integer(-2),
                Value::Integer(0),
                Value::Integer(1)
            ]
        );
        assert_eq!(inserted.rows[0][1], Value::Text("default timestamp".into()));
        assert_eq!(
            inserted.rows[1][1],
            Value::Text("explicit timestamp".into())
        );
        assert_eq!(
            inserted.rows[0][3],
            Value::Text("don't interpolate '?7'".into())
        );

        // This is the AST the parent hands to the expander: source relations
        // have already been rewritten to their guarded legacy projection.
        // The CTE's implicit column name includes the original bind slot.
        let updated = run(
            &db,
            r#"WITH words AS (SELECT ?4||'')
            INSERT INTO journal(id,kind,note)
            SELECT id, kind, words."?4||''" FROM (
                SELECT id, ts, kind, note, refs, resolution, resolved_at
                FROM main.thread_journal WHERE thread_id = 'own''er'
            ) AS journal CROSS JOIN words WHERE id = 1
            ON CONFLICT(id) DO UPDATE SET note = excluded.note || ?2
            RETURNING id, note, ?4 AS repeated"#,
            vec![
                Value::Null,
                Value::Text("!".into()),
                Value::Null,
                Value::Text("new".into()),
            ],
        )
        .await
        .unwrap();
        assert_eq!(updated.changed, 1);
        assert_eq!(
            updated.rows,
            [vec![
                Value::Integer(1),
                Value::Text("new!".into()),
                Value::Text("new".into())
            ]]
        );
        let other = db
            .connect()
            .await
            .unwrap()
            .query(
                "SELECT note FROM thread_journal WHERE thread_id='other' AND id=1",
                (),
            )
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(other.get::<String>(0).unwrap(), "other owner");

        let empty = run(
            &db,
            "INSERT INTO journal(kind,note)
            SELECT 'watch','not written' WHERE 0 RETURNING id, note",
            vec![],
        )
        .await
        .unwrap();
        assert_eq!(empty.columns, ["id", "note"]);
        assert_eq!(empty.changed, 0);
        assert!(empty.rows.is_empty());

        let snapshot = run(
            &db,
            "WITH snapshot AS (
                SELECT * FROM (
                    SELECT id, ts, kind, note, refs, resolution, resolved_at
                    FROM main.thread_journal WHERE thread_id = 'own''er'
                ) AS journal
            )
            INSERT INTO journal(kind,note)
            SELECT 'watch', printf('%d', (SELECT count(*) FROM snapshot))
            FROM snapshot ORDER BY id RETURNING id, note",
            vec![],
        )
        .await
        .unwrap();
        assert_eq!(
            snapshot.rows,
            (2..=5)
                .map(|id| vec![Value::Integer(id), Value::Text("4".into())])
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn late_constraint_failure_rolls_back_prior_rows_and_max_id_does_not_overflow() {
        let (_dir, db) = fixture().await;
        assert!(run(
            &db,
            "INSERT OR FAIL INTO journal(kind,note) VALUES
            ('watch','must roll back'),('watch','') RETURNING id",
            vec![]
        )
        .await
        .is_err());
        let inserted = run(
            &db,
            "INSERT INTO journal(kind,note) VALUES ('watch','first') RETURNING id",
            vec![],
        )
        .await
        .unwrap();
        assert_eq!(inserted.rows, [vec![Value::Integer(1)]]);

        let max = run(
            &db,
            "INSERT INTO journal(id,kind,note) VALUES
            (?1,'watch','explicit max'),(NULL,'watch','allocated') RETURNING id",
            vec![Value::Integer(i64::MAX)],
        )
        .await
        .unwrap();
        assert_eq!(max.changed, 2);
        assert_eq!(max.rows[0], [Value::Integer(i64::MAX)]);
        assert!(
            matches!(max.rows[1][0], Value::Integer(id) if (1..=(i64::MAX / 2 + 1)).contains(&id) && id != 1)
        );
    }
}
