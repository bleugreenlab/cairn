use cairn_core_base::threads::db_schema::{quote_identifier, CATALOG_TABLE_PREDICATE};
use cairn_db::storage::retention::is_thread_namespace;
use cairn_db::storage::DbResult;

use crate::threads::namespace::{query_all, SqlScope, SqlSource};

pub const OVERVIEW_DEFAULT_TABLES: usize = 40;
pub const OVERVIEW_MAX_TABLES: usize = 200;
const OVERVIEW_MAX_COLUMNS: usize = 8;

pub fn is_cairn_owned(name: &str) -> bool {
    name.starts_with("_cairn_")
        || name == "cairn_schema_migrations"
        || cairn_core_base::threads::db_schema::is_app_table(name)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OverviewParams {
    pub table: Option<String>,
    pub offset: usize,
    pub limit: Option<usize>,
    pub described: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnInfo {
    pub name: String,
    pub decl_type: String,
    pub not_null: bool,
    pub default: Option<String>,
    pub key_position: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedColumn {
    pub name: String,
    pub decl_type: String,
    pub key_position: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKey {
    pub from_table: String,
    pub from_columns: Vec<String>,
    pub to_table: String,
    pub to_columns: Vec<String>,
}

impl ForeignKey {
    pub fn outgoing(&self) -> String {
        format!(
            "({}) -> {}({})",
            self.from_columns.join(", "),
            self.to_table,
            self.to_columns.join(", ")
        )
    }

    pub fn incoming(&self) -> String {
        format!(
            "{}({}) -> ({})",
            self.from_table,
            self.from_columns.join(", "),
            self.to_columns.join(", ")
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableProjection {
    pub name: String,
    pub columns: Vec<ProjectedColumn>,
    pub references: Vec<ForeignKey>,
    pub referenced_by: Vec<ForeignKey>,
}

pub(crate) async fn read_columns(
    conn: &cairn_db::storage::TrackedConnection,
    scope: &SqlScope,
    table: &str,
) -> DbResult<Vec<ColumnInfo>> {
    let mut rows = scope
        .query(
            conn,
            format!("PRAGMA table_info({})", quote_identifier(table)),
            (),
        )
        .await?;
    let mut columns = Vec::new();
    while let Some(row) = rows.next().await? {
        let position = row.get::<i64>(5)?;
        columns.push(ColumnInfo {
            name: row.get::<String>(1)?,
            decl_type: row.get::<Option<String>>(2)?.unwrap_or_default(),
            not_null: row.get::<i64>(3)? != 0,
            default: row.get::<Option<String>>(4)?,
            key_position: u32::try_from(position)
                .ok()
                .filter(|position| *position > 0),
        });
    }
    Ok(columns)
}

async fn read_references(
    conn: &cairn_db::storage::TrackedConnection,
    scope: &SqlScope,
    table: &str,
) -> DbResult<Vec<(i64, i64, String, String, Option<String>)>> {
    let mut rows = scope.foreign_key_list(conn, table).await?;
    let mut references = Vec::new();
    while let Some(row) = rows.next().await? {
        references.push((
            row.get::<i64>(0)?,
            row.get::<i64>(1)?,
            row.get::<String>(2)?,
            row.get::<String>(3)?,
            row.get::<Option<String>>(4)?,
        ));
    }
    Ok(references)
}

fn key_columns(columns: &[ProjectedColumn]) -> Vec<String> {
    let mut keyed: Vec<&ProjectedColumn> = columns
        .iter()
        .filter(|column| column.key_position.is_some())
        .collect();
    keyed.sort_by_key(|column| column.key_position);
    keyed
        .into_iter()
        .map(|column| column.name.clone())
        .collect()
}

pub async fn schema_projection(db: &dyn SqlSource) -> DbResult<Vec<TableProjection>> {
    let scope = db.scope();
    db.local()
        .read(move |conn| {
            Box::pin(async move {
                let mut names = Vec::new();
                {
                    let mut rows = scope
                        .query(
                            conn,
                            format!(
                                "SELECT name FROM sqlite_schema WHERE {CATALOG_TABLE_PREDICATE} \
                             ORDER BY name"
                            ),
                            (),
                        )
                        .await?;
                    while let Some(row) = rows.next().await? {
                        names.push(row.get::<String>(0)?);
                    }
                }
                let mut tables = Vec::with_capacity(names.len());
                let mut declared = Vec::with_capacity(names.len());
                for name in names {
                    let columns: Vec<ProjectedColumn> = read_columns(conn, &scope, &name)
                        .await?
                        .into_iter()
                        .map(|column| ProjectedColumn {
                            name: column.name,
                            decl_type: column.decl_type,
                            key_position: column.key_position,
                        })
                        .collect();
                    declared.push(read_references(conn, &scope, &name).await?);
                    tables.push(TableProjection {
                        name,
                        columns,
                        references: Vec::new(),
                        referenced_by: Vec::new(),
                    });
                }
                let keys: std::collections::HashMap<String, Vec<String>> = tables
                    .iter()
                    .map(|table| (table.name.clone(), key_columns(&table.columns)))
                    .collect();
                let mut edges = Vec::new();
                for (table, mut rows) in tables.iter().zip(declared) {
                    rows.sort_by_key(|(id, seq, ..)| (*id, *seq));
                    let mut grouped: Vec<(i64, ForeignKey, bool)> = Vec::new();
                    for (id, _, parent, from, to) in rows {
                        if grouped.last().is_none_or(|(last, ..)| *last != id) {
                            grouped.push((
                                id,
                                ForeignKey {
                                    from_table: table.name.clone(),
                                    from_columns: Vec::new(),
                                    to_table: parent,
                                    to_columns: Vec::new(),
                                },
                                false,
                            ));
                        }
                        let (_, key, implicit) = grouped.last_mut().expect("pushed above");
                        key.from_columns.push(from);
                        match to {
                            Some(to) => key.to_columns.push(to),
                            None => *implicit = true,
                        }
                    }
                    edges.extend(grouped.into_iter().map(|(_, mut key, implicit)| {
                        if implicit {
                            key.to_columns = keys.get(&key.to_table).cloned().unwrap_or_default();
                        }
                        key
                    }));
                }
                for edge in edges {
                    if let Some(parent) =
                        tables.iter_mut().find(|table| table.name == edge.to_table)
                    {
                        parent.referenced_by.push(edge.clone());
                    }
                    if let Some(child) = tables
                        .iter_mut()
                        .find(|table| table.name == edge.from_table)
                    {
                        child.references.push(edge);
                    }
                }
                Ok(tables)
            })
        })
        .await
}

fn catalog_lines(table: &str, columns: &[String], detail: bool) -> Vec<String> {
    let Some((_, entry)) = crate::search::catalog::entry(table) else {
        return vec!["  (no catalog sentence for this table in this build)".to_string()];
    };
    let mut lines = vec![format!("  {}", entry.about)];
    let units: Vec<String> = columns
        .iter()
        .filter_map(|column| {
            entry
                .unit_of(column)
                .map(|unit| format!("{column} {}", unit.label()))
        })
        .collect();
    if !units.is_empty() {
        lines.push(format!("  times: {}", units.join(", ")));
    }
    if detail {
        if let Some(rows) = entry.rows {
            lines.push(format!("  rows read best at {rows}"));
        }
    }
    lines
}

fn catalog_fields(table: &str, columns: &[String]) -> serde_json::Value {
    let Some((_, entry)) = crate::search::catalog::entry(table) else {
        return serde_json::json!({});
    };
    let units: serde_json::Map<String, serde_json::Value> = columns
        .iter()
        .filter_map(|column| {
            entry
                .unit_of(column)
                .map(|unit| (column.clone(), serde_json::json!(unit.label())))
        })
        .collect();
    let mut fields = serde_json::json!({"about": entry.about, "timeUnits": units});
    if let Some(rows) = entry.rows {
        fields["rowsAt"] = serde_json::json!(rows);
    }
    fields
}

impl OverviewParams {
    fn select(&self, tables: Vec<String>) -> Vec<String> {
        match &self.table {
            Some(table) => tables.into_iter().filter(|name| name == table).collect(),
            None => {
                let mut selected: Vec<String> = tables.into_iter().skip(self.offset).collect();
                if let Some(limit) = self.limit {
                    selected.truncate(limit);
                }
                selected
            }
        }
    }
}

pub async fn render_source(db: &dyn SqlSource) -> DbResult<String> {
    let scope = db.scope();
    db.local()
        .read(move |conn| {
            Box::pin(async move {
                let mut rows = scope
                    .query(
                        conn,
                        "SELECT schema.type, schema.name, schema.sql \
                     FROM sqlite_schema AS schema \
                     WHERE schema.sql IS NOT NULL \
                       AND substr(schema.name, 1, 7) <> 'sqlite_' \
                       AND substr(schema.name, 1, 17) <> '__turso_internal_' \
                     ORDER BY CASE schema.type \
                         WHEN 'table' THEN 0 WHEN 'view' THEN 1 \
                         WHEN 'index' THEN 2 WHEN 'trigger' THEN 3 ELSE 4 END, \
                         schema.name, schema.type",
                        (),
                    )
                    .await?;
                let mut objects = Vec::new();
                while let Some(row) = rows.next().await? {
                    let kind = row.get::<String>(0)?;
                    let name = row.get::<String>(1)?;
                    let sql = row.get::<String>(2)?;
                    let owner = if is_cairn_owned(&name) {
                        "cairn-owned"
                    } else {
                        "agent-owned"
                    };
                    objects.push(format!(
                        "-- {owner} {kind}: {name}\n{};",
                        sql.trim().trim_end_matches(';')
                    ));
                }
                Ok(if objects.is_empty() {
                    "-- No schema objects".to_string()
                } else {
                    objects.join("\n\n")
                })
            })
        })
        .await
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaOverview {
    pub body: String,
    pub total_tables: usize,
    pub shown_tables: usize,
}

pub async fn render_overview(
    db: &dyn SqlSource,
    params: &OverviewParams,
) -> DbResult<SchemaOverview> {
    let mut catalog = read_catalog(db).await?;
    let total_tables = catalog.tables.len();
    let selected = params.select(catalog.tables);

    let detail = params.table.is_some();
    let census = match db.scope() {
        SqlScope::App => cairn_db::storage::census::latest_table_rows(db.local())
            .await
            .ok()
            .flatten(),
        SqlScope::Thread(_) => None,
    };
    let mut rendered = Vec::with_capacity(selected.len());
    for table in &selected {
        let indexes = catalog.indexes.remove(table).unwrap_or_default();
        let counted = census
            .as_ref()
            .and_then(|c| c.rows.get(table).map(|rows| (*rows, c.taken_at)));
        rendered.extend(
            describe_table(
                db,
                table.clone(),
                indexes,
                detail,
                counted,
                params.described,
            )
            .await?,
        );
    }
    if let Some(table) = &params.table {
        if selected.is_empty() {
            rendered.push(format!("Table '{table}' not found"));
        } else if params.described {
            rendered.extend(relation_lines(db, table).await?);
        }
    } else if catalog.thread_tables > 0 {
        rendered.push(thread_tables_line(catalog.thread_tables));
    }
    Ok(SchemaOverview {
        body: if rendered.is_empty() {
            "(no user tables)".to_string()
        } else {
            rendered.join("\n")
        },
        total_tables: if detail { selected.len() } else { total_tables },
        shown_tables: selected.len(),
    })
}

async fn relation_lines(db: &dyn SqlSource, table: &str) -> DbResult<Vec<String>> {
    let Some(projection) = schema_projection(db)
        .await?
        .into_iter()
        .find(|projection| projection.name == table)
    else {
        return Ok(Vec::new());
    };
    let mut lines = Vec::new();
    if !projection.references.is_empty() {
        let edges: Vec<String> = projection
            .references
            .iter()
            .map(ForeignKey::outgoing)
            .collect();
        lines.push(format!("  references: {}", edges.join("; ")));
    }
    if !projection.referenced_by.is_empty() {
        let edges: Vec<String> = projection
            .referenced_by
            .iter()
            .map(ForeignKey::incoming)
            .collect();
        lines.push(format!("  referenced by: {}", edges.join("; ")));
    }
    Ok(lines)
}

type IndexEntry = (String, Option<String>);

struct Catalog {
    tables: Vec<String>,
    indexes: std::collections::HashMap<String, Vec<IndexEntry>>,
    thread_tables: usize,
}

fn thread_tables_line(count: usize) -> String {
    format!(
        "{count} tables that threads made (thread_obj_<n>) are listed under their own names in each thread's database: cairn://p/PROJECT/THREAD/db"
    )
}

async fn read_catalog(db: &dyn SqlSource) -> DbResult<Catalog> {
    let in_app = db.scope() == SqlScope::App;
    let objects = query_all(
        db,
        format!(
            "SELECT type, name, tbl_name, sql FROM sqlite_schema \
             WHERE ({CATALOG_TABLE_PREDICATE}) OR type = 'index' \
             ORDER BY name"
        ),
        (),
        |row| {
            Ok((
                row.get::<String>(0)?,
                row.get::<String>(1)?,
                row.get::<String>(2)?,
                row.get::<Option<String>>(3)?,
            ))
        },
    )
    .await?;
    let mut catalog = Catalog {
        tables: Vec::new(),
        indexes: std::collections::HashMap::new(),
        thread_tables: 0,
    };
    for (kind, name, table, sql) in objects {
        if in_app && is_thread_namespace(&table) {
            catalog.thread_tables += usize::from(kind == "table");
            continue;
        }
        if kind == "index" {
            catalog.indexes.entry(table).or_default().push((name, sql));
        } else {
            catalog.tables.push(name);
        }
    }
    catalog
        .tables
        .sort_by_key(|name| !cairn_core_base::threads::db_schema::is_app_table(name));
    Ok(catalog)
}

fn rowid_high_water_sql(quoted_table: &str) -> String {
    format!("SELECT max(rowid) FROM {quoted_table}")
}

fn size_note(high_water: Option<i64>, counted: Option<(i64, i64)>) -> String {
    let Some(rowid) = high_water else {
        return " — empty".to_string();
    };
    match counted {
        Some((rows, taken_at)) => {
            let date = chrono::DateTime::from_timestamp(taken_at, 0).map_or_else(
                || taken_at.to_string(),
                |at| at.format("%Y-%m-%d").to_string(),
            );
            format!(" — max rowid {rowid}, ~{rows} rows as of {date}")
        }
        None => format!(" — max rowid {rowid}"),
    }
}

async fn describe_table(
    db: &dyn SqlSource,
    table: String,
    indexes: Vec<IndexEntry>,
    detail: bool,
    counted: Option<(i64, i64)>,
    described: bool,
) -> DbResult<Vec<String>> {
    let scope = db.scope();
    db.local()
        .read(move |conn| {
            Box::pin(async move {
                let quoted = quote_identifier(&table);
                let mut names = Vec::new();
                let mut columns = Vec::new();
                for info in read_columns(conn, &scope, &table).await? {
                    let mut column = if info.decl_type.is_empty() {
                        info.name.clone()
                    } else {
                        format!("{} {}", info.name, info.decl_type)
                    };
                    if info.key_position.is_some() {
                        column.push_str(" pk");
                    }
                    if info.not_null {
                        column.push_str(" not null");
                    }
                    if let Some(default) = info.default {
                        column.push_str(&format!(" default {default}"));
                    }
                    names.push(info.name);
                    columns.push(column);
                }
                let omitted = columns.len().saturating_sub(OVERVIEW_MAX_COLUMNS);
                if !detail && omitted > 0 {
                    columns.truncate(OVERVIEW_MAX_COLUMNS);
                    columns.push(format!("… {omitted} more → ?table={table}"));
                }

                // WHY: A declared rowid shadows the hidden key, turning this seek into a scan.
                let size = if names.iter().any(|name| name.eq_ignore_ascii_case("rowid")) {
                    String::new()
                } else {
                    let mut rows = scope.query(conn, rowid_high_water_sql(&quoted), ()).await?;
                    let high_water = match rows.next().await? {
                        Some(row) => row.get::<Option<i64>>(0)?,
                        None => None,
                    };
                    size_note(high_water, counted)
                };
                let owner = if is_cairn_owned(&table) {
                    " · cairn-owned shape, rows are yours"
                } else {
                    ""
                };
                let mut lines = vec![format!("{table}({}){size}{owner}", columns.join(", "))];
                if described {
                    lines.extend(catalog_lines(&table, &names, detail));
                }

                if detail {
                    for (name, sql) in indexes {
                        lines.push(format!(
                            "  {}",
                            render_index(conn, &scope, &name, sql).await?
                        ));
                    }
                } else if !indexes.is_empty() {
                    let noun = if indexes.len() == 1 {
                        "index"
                    } else {
                        "indexes"
                    };
                    lines.push(format!("  {} {noun} → ?table={table}", indexes.len()));
                }
                Ok(lines)
            })
        })
        .await
}

pub async fn overview_document(
    db: &dyn SqlSource,
    params: &OverviewParams,
    root: &str,
    writable: bool,
) -> DbResult<SchemaOverview> {
    let mut catalog = read_catalog(db).await?;
    let total_tables = catalog.tables.len();
    let detail = params.table.is_some();
    let selected = params.select(catalog.tables);
    let mut tables = Vec::with_capacity(selected.len());
    for table in &selected {
        let indexes = catalog.indexes.remove(table).unwrap_or_default();
        if let Some(entry) = table_document(
            db,
            table.clone(),
            indexes,
            detail,
            writable,
            params.described,
        )
        .await?
        {
            tables.push(entry);
        }
    }
    if let Some(table) = params.table.as_ref().filter(|_| params.described) {
        let projection = schema_projection(db)
            .await?
            .into_iter()
            .find(|projection| projection.name == *table);
        if let (Some(projection), Some(entry)) = (projection, tables.first_mut()) {
            let edges = |keys: &[ForeignKey]| -> Vec<serde_json::Value> {
                keys.iter()
                    .map(|key| {
                        serde_json::json!({
                            "fromTable": key.from_table,
                            "fromColumns": key.from_columns,
                            "toTable": key.to_table,
                            "toColumns": key.to_columns,
                        })
                    })
                    .collect()
            };
            entry["references"] = edges(&projection.references).into();
            entry["referencedBy"] = edges(&projection.referenced_by).into();
        }
    }
    let shown_tables = tables.len();
    let total = if detail { shown_tables } else { total_tables };
    let document = serde_json::json!({
        "uri": root,
        "writable": writable,
        "total": total,
        "threadTables": catalog.thread_tables,
        "offset": if detail { 0 } else { params.offset },
        "limit": params.limit,
        "tables": tables,
    });
    Ok(SchemaOverview {
        body: document.to_string(),
        total_tables: total,
        shown_tables,
    })
}

async fn table_document(
    db: &dyn SqlSource,
    table: String,
    indexes: Vec<IndexEntry>,
    detail: bool,
    count: bool,
    described: bool,
) -> DbResult<Option<serde_json::Value>> {
    use crate::resource_support::sql_rows::TableShape;
    use serde_json::{json, Value};

    let scope = db.scope();
    db.local()
        .read(move |conn| {
            Box::pin(async move {
                let Some(shape) = TableShape::load(conn, &scope, &table).await? else {
                    return Ok(None);
                };
                let shadowed = shape
                    .columns
                    .iter()
                    .any(|column| column.name.eq_ignore_ascii_case("rowid"));
                let max_rowid = if shadowed {
                    None
                } else {
                    let mut rows = scope
                        .query(conn, rowid_high_water_sql(&quote_identifier(&table)), ())
                        .await?;
                    match rows.next().await? {
                        Some(row) => row.get::<Option<i64>>(0)?,
                        None => None,
                    }
                };
                let mut entry = json!({
                    "name": table,
                    "maxRowid": max_rowid,
                    "primaryKey": shape.primary_key().map(|column| column.name.clone()),
                });
                if is_cairn_owned(&table) {
                    entry["cairnOwned"] = json!(true);
                }
                if described {
                    let names: Vec<String> = shape
                        .columns
                        .iter()
                        .map(|column| column.name.clone())
                        .collect();
                    if let Value::Object(fields) = catalog_fields(&table, &names) {
                        for (key, value) in fields {
                            entry[key] = value;
                        }
                    }
                }
                if count {
                    let sql = format!("SELECT count(*) FROM {}", quote_identifier(&table));
                    let mut rows = scope.query(conn, sql, ()).await?;
                    let counted = match rows.next().await? {
                        Some(row) => row.get::<i64>(0)?,
                        None => 0,
                    };
                    entry["rows"] = json!(counted);
                }
                if detail {
                    let columns: Vec<Value> = shape
                        .columns
                        .iter()
                        .map(|column| {
                            json!({
                                "name": column.name,
                                "type": column.decl_type,
                                "notNull": column.not_null,
                                "default": column.default,
                                "primaryKey": column.pk > 0,
                                "generated": shape.is_rowid_alias(column),
                                "requiredForInsert": shape.required_for_insert(column),
                            })
                        })
                        .collect();
                    let mut rendered = Vec::with_capacity(indexes.len());
                    for (name, sql) in indexes {
                        rendered.push(Value::String(render_index(conn, &scope, &name, sql).await?));
                    }
                    entry["columns"] = Value::Array(columns);
                    entry["indexes"] = Value::Array(rendered);
                }
                Ok(Some(entry))
            })
        })
        .await
}

async fn render_index(
    conn: &cairn_db::storage::TrackedConnection,
    scope: &SqlScope,
    name: &str,
    sql: Option<String>,
) -> DbResult<String> {
    let Some(sql) = sql else {
        let mut rows = scope
            .query(
                conn,
                format!("PRAGMA index_info({})", quote_identifier(name)),
                (),
            )
            .await?;
        let mut columns = Vec::new();
        while let Some(row) = rows.next().await? {
            columns.push(row.get::<String>(2)?);
        }
        return Ok(format!("unique index {name} ({})", columns.join(", ")));
    };
    Ok(
        match crate::resource_support::sql_policy::parse_create_index(&sql) {
            Some(definition) => {
                let mut line = String::new();
                if definition.unique {
                    line.push_str("unique ");
                }
                if definition.predicate.is_some() {
                    line.push_str("partial ");
                }
                line.push_str(&format!("index {name} ({})", definition.terms.join(", ")));
                if let Some(predicate) = definition.predicate {
                    line.push_str(&format!(" WHERE {predicate}"));
                }
                line
            }
            None => format!(
                "index {name}: {}",
                crate::resource_support::sql_policy::collapse_whitespace(&sql)
            ),
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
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
                && !program.iter().any(|(at, inner, to)| {
                    inner == "Goto" && (*start..*edge).contains(at) && to > edge
                })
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
}
