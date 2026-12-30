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
    let Some((_, entry)) = cairn_core_base::search_catalog::entry(table) else {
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
    let Some((_, entry)) = cairn_core_base::search_catalog::entry(table) else {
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
        "{count} tables that threads made (thread_obj_<n>) are listed under their own names in each thread's database: cairn://p/PROJECT/t/THREAD/db"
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

#[doc(hidden)]
pub fn rowid_high_water_sql(quoted_table: &str) -> String {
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
