use cairn_common::query::QueryParam;
use cairn_core_base::resource_support::paging::ReadLimits;
use cairn_core_base::resource_support::query::find_query_value;
use cairn_core_base::resource_support::sql_policy::validate_read_only_sql;
use cairn_core_base::resource_support::sql_values::{
    enter_query_only, escape_sql_text, render_sql_value, sql_value_to_json, DB_SQL_DEFAULT_LIMIT,
    DB_SQL_MAX_LIMIT,
};
use cairn_core_base::storage::{AdHoc, AdHocRead};
use cairn_core_base::threads::namespace::SqlSource;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DbSqlFormat {
    Text,
    Json,
}

#[derive(Debug)]
pub(super) struct DbSqlProjection {
    pub(super) sql: String,
    pub(super) offset: usize,
    pub(super) limit: Option<usize>,
    pub(super) format: DbSqlFormat,
    pub(super) allow_scan: bool,
    pub(super) limits: ReadLimits,
}

pub(super) fn parse_db_sql_projection_with(
    params: &[QueryParam],
    allowed_extra: &[&str],
    resource: &str,
    limits: ReadLimits,
) -> Result<DbSqlProjection, String> {
    let sql = find_query_value(params, "sql")
        .ok_or_else(|| format!("{resource} requires a 'sql' query parameter"))?
        .to_string();
    let offset = match find_query_value(params, "offset") {
        Some(value) => value
            .parse::<usize>()
            .map_err(|_| format!("Invalid integer for query parameter 'offset': {value}"))?,
        None => 0,
    };
    let limit = limits.parse_limit(params, DB_SQL_DEFAULT_LIMIT, Some(DB_SQL_MAX_LIMIT))?;
    let format = match find_query_value(params, "format") {
        None => DbSqlFormat::Text,
        Some("json") => DbSqlFormat::Json,
        Some(value) => {
            return Err(format!(
                "Invalid value for query parameter 'format': {value} (accepted: json; omit format for tab-separated text)"
            ))
        }
    };

    let supports_scan_opt_in = matches!(resource, "cairn://db" | "cairn://dev/db");
    let allow_scan =
        cairn_common::query::parse_flag(find_query_value(params, "allow_scan"), "allow_scan")?
            .unwrap_or(false);
    if let Some(unsupported) = params.iter().find(|param| {
        !(matches!(param.key.as_str(), "sql" | "offset" | "limit" | "format")
            || (supports_scan_opt_in && param.key == "allow_scan"))
            && !allowed_extra.contains(&param.key.as_str())
    }) {
        return Err(format!(
            "Unsupported query parameter '{}' for {resource}",
            unsupported.key
        ));
    }
    validate_read_only_sql(&sql)?;
    Ok(DbSqlProjection {
        sql,
        offset,
        limit,
        format,
        allow_scan,
        limits,
    })
}

pub(super) struct SqlPage {
    pub(super) body: String,
    pub(super) shown: usize,
    pub(super) total: Option<usize>,
    pub(super) prelude_lines: usize,
    pub(super) plan: Option<Vec<String>>,
}

pub(super) async fn run_sql_projection(
    db: &dyn SqlSource,
    projection: &DbSqlProjection,
    read: AdHocRead,
    check_scan: bool,
) -> cairn_core_base::storage::DbResult<AdHoc<SqlPage>> {
    let sql = projection
        .sql
        .trim()
        .trim_end_matches(';')
        .trim()
        .to_string();
    let offset = projection.offset;
    let limit = projection.limit;
    let format = projection.format;
    let limits = projection.limits;
    let check_scan = check_scan && !projection.allow_scan;
    let scope = db.scope();
    db.local()
        .read_ad_hoc(read, move |conn| {
            let (sql, scope) = (sql.clone(), scope.clone());
            Box::pin(async move {
                enter_query_only(conn).await;
                let plan = if check_scan {
                    cairn_core_base::resource_support::sql_values::guard_scan(
                        conn,
                        &scope,
                        &sql,
                        "&allow_scan=true",
                    )
                    .await?
                } else {
                    None
                };
                let mut rows = scope.query(conn, &sql, ()).await?;
                let columns = rows.column_names();
                let prelude_lines = match format {
                    DbSqlFormat::Text => usize::from(!columns.is_empty()),
                    DbSqlFormat::Json => 1,
                };
                let mut rendered_rows = Vec::new();
                let mut seen = 0usize;
                let mut has_more = false;
                while let Some(row) = rows.next().await? {
                    if seen < offset {
                        seen += 1;
                        continue;
                    }
                    if limit.is_some_and(|limit| rendered_rows.len() >= limit) {
                        has_more = true;
                        break;
                    }
                    match format {
                        DbSqlFormat::Text => {
                            let mut rendered = Vec::with_capacity(row.column_count());
                            for idx in 0..row.column_count() {
                                rendered.push(render_sql_value(row.get_value(idx)?, limits));
                            }
                            rendered_rows.push(rendered.join("\t"));
                        }
                        DbSqlFormat::Json => {
                            let mut values = Vec::with_capacity(row.column_count());
                            for idx in 0..row.column_count() {
                                values.push(sql_value_to_json(row.get_value(idx)?));
                            }
                            rendered_rows.push(
                                serde_json::json!({ "type": "row", "values": values }).to_string(),
                            );
                        }
                    }
                    seen += 1;
                }
                let total = {
                    while rows.next().await?.is_some() {
                        seen += 1;
                    }
                    Some(seen + usize::from(has_more))
                };
                let body = match format {
                    DbSqlFormat::Text => render_sql_rows(columns, &rendered_rows),
                    DbSqlFormat::Json => {
                        render_sql_json_lines(columns, &rendered_rows, offset, limit, has_more)
                    }
                };
                Ok(SqlPage {
                    body,
                    shown: rendered_rows.len(),
                    total,
                    prelude_lines,
                    plan,
                })
            })
        })
        .await
}

fn render_sql_rows(columns: Vec<String>, rendered_rows: &[String]) -> String {
    let header = if columns.is_empty() {
        String::new()
    } else {
        columns
            .iter()
            .enumerate()
            .map(|(idx, name)| {
                if name.is_empty() {
                    format!("column_{}", idx + 1)
                } else {
                    escape_sql_text(name)
                }
            })
            .collect::<Vec<_>>()
            .join("\t")
    };
    if rendered_rows.is_empty() {
        if header.is_empty() {
            "(0 rows)".to_string()
        } else {
            format!("{header}\n(0 rows)")
        }
    } else if header.is_empty() {
        rendered_rows.join("\n")
    } else {
        format!("{}\n{}", header, rendered_rows.join("\n"))
    }
}

fn render_sql_json_lines(
    columns: Vec<String>,
    rendered_rows: &[String],
    offset: usize,
    limit: Option<usize>,
    has_more: bool,
) -> String {
    let mut lines = Vec::with_capacity(rendered_rows.len() + 1);
    lines.push(
        serde_json::json!({
            "type": "columns",
            "columns": columns,
            "offset": offset,
            "limit": limit,
            "hasMore": has_more,
        })
        .to_string(),
    );
    lines.extend(rendered_rows.iter().cloned());
    lines.join("\n")
}
