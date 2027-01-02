use cairn_common::query::QueryParam;
use cairn_common::read::{Affordance, BodyFormat, NaturalUnit};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::paging::ReadLimits;
use cairn_core_base::resource_support::query::find_query_value;
use cairn_core_base::resource_support::sql_policy;
use cairn_core_base::resource_support::sql_values::enter_query_only;
use cairn_core_base::resource_support::values::RenderedResource;
use cairn_core_base::storage::{AdHoc, AdHocRead, SLOW_AD_HOC_READ};
use cairn_core_base::threads::namespace::SqlSource;

use super::sql_projection::{
    parse_db_sql_projection_with, run_sql_projection, DbSqlFormat, DbSqlProjection, SqlPage,
};

pub(crate) const DB_SQL_READ_BOUND: std::time::Duration = std::time::Duration::from_secs(60);

pub(crate) async fn run_condition_sql(
    db: &dyn SqlSource,
    sql: &str,
) -> cairn_core_base::storage::DbResult<(String, usize, Option<usize>)> {
    run_sql_projection(
        db,
        &DbSqlProjection {
            sql: sql.to_string(),
            offset: 0,
            limit: Some(3),
            format: DbSqlFormat::Text,
            allow_scan: false,
            limits: ReadLimits::Paged,
        },
        AdHocRead {
            bound: DB_SQL_READ_BOUND,
            on_behalf_of: None,
        },
        false,
    )
    .await
    .map(|read| (read.value.body, read.value.shown, read.value.total))
}

async fn produce_schema_overview(
    db: &dyn SqlSource,
    params: &[QueryParam],
    affordance: Option<Affordance>,
    resource: &str,
    writable: bool,
    limits: ReadLimits,
) -> RenderedResource {
    if let Some(unsupported) = params
        .iter()
        .find(|param| !matches!(param.key.as_str(), "table" | "offset" | "limit" | "format"))
    {
        return RenderedResource::failed(
            format!(
                "Unsupported query parameter '{}' for {resource}",
                unsupported.key
            ),
            affordance,
        );
    }
    let offset = match find_query_value(params, "offset").map_or(Ok(0), |value| {
        value
            .parse::<usize>()
            .map_err(|_| format!("Invalid integer for query parameter 'offset': {value}"))
    }) {
        Ok(value) => value,
        Err(error) => return sql_read_failure(error, wants_json(params), affordance),
    };
    let limit = match limits.parse_limit(
        params,
        cairn_core_base::resource_support::sql_schema::OVERVIEW_DEFAULT_TABLES,
        Some(cairn_core_base::resource_support::sql_schema::OVERVIEW_MAX_TABLES),
    ) {
        Ok(value) => value,
        Err(error) => return sql_read_failure(error, wants_json(params), affordance),
    };
    let json = match find_query_value(params, "format") {
        None => false,
        Some("json") => true,
        Some(value) => {
            return RenderedResource::failed(
                format!(
                    "Invalid value for query parameter 'format': {value} (accepted: json; omit format for text)"
                ),
                affordance,
            )
        }
    };
    let overview_params = cairn_core_base::resource_support::sql_schema::OverviewParams {
        table: find_query_value(params, "table").map(str::to_string),
        offset,
        limit,
        described: resource == "cairn://db",
    };
    let overview = if json {
        cairn_core_base::resource_support::sql_schema::overview_document(
            db,
            &overview_params,
            resource,
            writable,
        )
        .await
    } else {
        cairn_core_base::resource_support::sql_schema::render_overview(db, &overview_params).await
    };
    let overview = match overview {
        Ok(overview) => overview,
        Err(error) => {
            return sql_read_failure(
                format!("Failed to inspect database schema: {error}"),
                json,
                affordance,
            )
        }
    };
    RenderedResource {
        body_format: if wants_json(params) {
            BodyFormat::Text
        } else {
            BodyFormat::Markdown
        },
        content: overview.body,
        natural_unit: NaturalUnit::Record,
        unit_noun: Some("tables"),
        total_units: Some(overview.total_tables),
        shown_units: Some(overview.shown_tables),
        offset: Some(offset as i64),
        limit,
        match_count: None,
        grep_shown: None,
        record_prelude_lines: None,
        more_records: false,
        unit_ends: None,
        affordance,
        images: Vec::new(),
        failed: false,
        adjustments: Vec::new(),
        continue_at: None,
        elapsed: None,
        notes: Vec::new(),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SqlResourceMode {
    App,
    EnrolledPageApp,
    Thread,
}

pub(super) async fn produce_sql_resource(
    db: &dyn SqlSource,
    params: &[QueryParam],
    affordance: Option<Affordance>,
    resource: &str,
    mode: SqlResourceMode,
    read: AdHocRead,
    limits: ReadLimits,
) -> RenderedResource {
    if find_query_value(params, "sql").is_none() {
        if mode == SqlResourceMode::EnrolledPageApp {
            return RenderedResource::failed(
                "A page reads application rows, not the database catalog.".to_owned(),
                affordance,
            );
        }
        let writable = mode == SqlResourceMode::Thread;
        return produce_schema_overview(db, params, affordance, resource, writable, limits).await;
    }
    let json = wants_json(params);
    let raw_sql = find_query_value(params, "sql").unwrap_or_default();
    let mut adjustments = Vec::new();
    let mut outcome = attempt_sql_read(
        db,
        params,
        resource,
        read.clone(),
        limits,
        mode != SqlResourceMode::Thread,
    )
    .await;
    if mode != SqlResourceMode::EnrolledPageApp
        && matches!(
            outcome,
            Err(SqlReadFailure::Refused(_) | SqlReadFailure::Failed { .. })
        )
    {
        if let Some(decoded) = sql_policy::url_decoded_sql(raw_sql) {
            let decoded_params = with_query_value(params, "sql", &decoded);
            let decoded_outcome = attempt_sql_read(
                db,
                &decoded_params,
                resource,
                read,
                limits,
                mode != SqlResourceMode::Thread,
            )
            .await;
            if matches!(
                decoded_outcome,
                Ok(_)
                    | Err(SqlReadFailure::Cut { .. }
                        | SqlReadFailure::InterruptedForMaintenance { .. })
            ) {
                adjustments.push(sql_policy::url_decoded_sql_adjustment().to_string());
                outcome = decoded_outcome;
            }
        }
    }
    match outcome {
        Ok((projection, read)) => {
            let notes = sql_read_notes(db, &projection, &read, resource).await;
            let elapsed = Some(read.elapsed);
            let page = read.value;
            RenderedResource {
                body_format: if json {
                    BodyFormat::Text
                } else {
                    BodyFormat::Rows
                },
                content: page.body,
                natural_unit: NaturalUnit::Record,
                unit_noun: Some("rows"),
                total_units: page.total,
                shown_units: Some(page.shown),
                offset: Some(projection.offset as i64),
                limit: projection.limit,
                match_count: None,
                grep_shown: None,
                record_prelude_lines: Some(page.prelude_lines),
                more_records: false,
                unit_ends: None,
                affordance,
                images: Vec::new(),
                failed: false,
                adjustments,
                elapsed,
                notes,
                continue_at: None,
            }
        }
        Err(SqlReadFailure::Refused(error)) => sql_read_failure(
            sql_policy::with_encoding_hint(error, raw_sql),
            json,
            affordance,
        ),
        Err(SqlReadFailure::Failed { error, elapsed }) => sql_read_failure(
            sql_policy::with_encoding_hint(
                format!("SQL query failed after {elapsed:.1?}: {error}"),
                raw_sql,
            ),
            json,
            affordance,
        ),
        Err(SqlReadFailure::Cut { bound, elapsed }) => sql_read_failure(
            sql_read_bound_refusal(resource, raw_sql, bound, elapsed),
            json,
            affordance,
        ),
        Err(SqlReadFailure::InterruptedForMaintenance {
            elapsed,
            attempts,
            still_closed_after,
        }) => sql_read_failure(
            format!(
                "{} Narrow it (an indexed predicate, a LIMIT) so it finishes between folds, or \
                 run it against a clone (docs/retention.md, \"Taking a census\").",
                cairn_core_base::resource_support::sql_values::maintenance_interruption(
                    elapsed,
                    attempts,
                    still_closed_after,
                )
            ),
            json,
            affordance,
        ),
    }
}

async fn sql_read_notes(
    db: &dyn SqlSource,
    projection: &DbSqlProjection,
    read: &AdHoc<SqlPage>,
    resource: &str,
) -> Vec<String> {
    let mut notes = Vec::new();
    if let Some(retry) = &read.retried {
        notes.push(cairn_core_base::resource_support::sql_values::maintenance_retry_note(retry));
    }
    if read.elapsed < SLOW_AD_HOC_READ {
        return notes;
    }
    notes.push(
        "A read this long holds a connection the database's maintenance waits on (the log \
         cannot fold until it ends)."
            .to_string(),
    );
    let (shown, total) = (read.value.shown, read.value.total);
    let hint = match slow_read_hint(&projection.sql, shown, total, None, resource) {
        Some(hint) => Some(hint),
        None => {
            let fallback;
            let plan = match read.value.plan.as_deref() {
                Some(plan) => Some(plan),
                None => {
                    fallback = query_plan(db, &projection.sql).await;
                    fallback.as_deref()
                }
            };
            slow_read_hint(&projection.sql, shown, total, plan, resource)
        }
    };
    notes.extend(hint);
    notes
}

const QUERY_PLAN_BOUND: std::time::Duration = std::time::Duration::from_secs(5);

async fn query_plan(db: &dyn SqlSource, sql: &str) -> Option<Vec<String>> {
    let sql = sql.trim().trim_end_matches(';').trim().to_owned();
    let scope = db.scope();
    db.local()
        .read_ad_hoc(
            AdHocRead {
                bound: QUERY_PLAN_BOUND,
                on_behalf_of: None,
            },
            move |conn| {
                let (sql, scope) = (sql.clone(), scope.clone());
                Box::pin(async move {
                    enter_query_only(conn).await;
                    cairn_core_base::resource_support::sql_values::query_plan(conn, &scope, &sql)
                        .await
                })
            },
        )
        .await
        .ok()
        .map(|read| read.value)
}

pub(super) fn slow_read_hint(
    sql: &str,
    shown: usize,
    total: Option<usize>,
    plan: Option<&[String]>,
    resource: &str,
) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    let words: Vec<&str> = lower
        .split(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
        .filter(|word| !word.is_empty())
        .collect();
    let has_word = |word: &str| words.contains(&word);
    let compact: String = lower.split_whitespace().collect();
    if compact.contains("count(*)") && !has_word("where") {
        return Some(format!(
            "Cheaper: the bare {resource} overview gives each table's max rowid, a size that \
             costs a seek rather than a count."
        ));
    }
    if !has_word("limit") && total.is_some_and(|total| total > shown) {
        return Some(
            "Cheaper: add LIMIT to the statement. ?limit= pages the reply, but every row is \
             still stepped to count the total."
                .to_string(),
        );
    }
    plan?.iter().find_map(|detail| {
        let scanned = cairn_core_base::resource_support::sql_values::unindexed_scan(detail)?;
        let table = scanned.split_whitespace().next()?;
        Some(format!(
            "It scans {table}; filter on an indexed column ({resource}?table={table} lists \
             them)."
        ))
    })
}

enum SqlReadFailure {
    Refused(String),
    Cut {
        bound: std::time::Duration,
        elapsed: std::time::Duration,
    },
    Failed {
        error: cairn_core_base::storage::DbError,
        elapsed: std::time::Duration,
    },
    InterruptedForMaintenance {
        elapsed: std::time::Duration,
        attempts: usize,
        still_closed_after: Option<std::time::Duration>,
    },
}

async fn attempt_sql_read(
    db: &dyn SqlSource,
    params: &[QueryParam],
    resource: &str,
    read: AdHocRead,
    limits: ReadLimits,
    check_scan: bool,
) -> Result<(DbSqlProjection, AdHoc<SqlPage>), SqlReadFailure> {
    let projection = parse_db_sql_projection_with(params, &[], resource, limits)
        .map_err(SqlReadFailure::Refused)?;
    let started = std::time::Instant::now();
    match run_sql_projection(db, &projection, read, check_scan).await {
        Ok(page) => Ok((projection, page)),
        Err(cairn_core_base::storage::DbError::ScanRefused(message)) => {
            Err(SqlReadFailure::Refused(message))
        }
        Err(cairn_core_base::storage::DbError::ReadBoundExceeded { bound, elapsed, .. }) => {
            Err(SqlReadFailure::Cut { bound, elapsed })
        }
        Err(cairn_core_base::storage::DbError::ReadInterruptedForMaintenance {
            elapsed,
            attempts,
            still_closed_after,
            ..
        }) => Err(SqlReadFailure::InterruptedForMaintenance {
            elapsed,
            attempts,
            still_closed_after,
        }),
        Err(error) => Err(SqlReadFailure::Failed {
            error,
            elapsed: started.elapsed(),
        }),
    }
}

fn with_query_value(params: &[QueryParam], key: &str, value: &str) -> Vec<QueryParam> {
    params
        .iter()
        .map(|param| QueryParam {
            key: param.key.clone(),
            value: if param.key == key {
                value.to_string()
            } else {
                param.value.clone()
            },
        })
        .collect()
}

pub(super) fn wants_json(params: &[QueryParam]) -> bool {
    find_query_value(params, "format") == Some("json")
}

pub(super) fn sql_read_failure(
    message: String,
    json: bool,
    affordance: Option<Affordance>,
) -> RenderedResource {
    let content = if json && !message.starts_with("Unsupported query parameter") {
        serde_json::json!({ "type": "error", "error": message }).to_string()
    } else {
        message
    };
    RenderedResource::failed(content, affordance)
}

pub(super) fn sql_read_bound_refusal(
    resource: &str,
    sql: &str,
    bound: std::time::Duration,
    elapsed: std::time::Duration,
) -> String {
    const HEAD_CHARS: usize = 80;
    let collapsed = sql.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut head: String = collapsed.chars().take(HEAD_CHARS).collect();
    if collapsed.chars().count() > HEAD_CHARS {
        head.push('…');
    }
    format!(
        "SQL query stopped after {elapsed:.1?}: {resource}?sql= reads are bounded at {bound:?}. \
         A read that runs long holds a snapshot of the live database open, which keeps every \
         later row version in memory and stops the log from folding until it ends.\n\
         Statement: {head}\n\
         Instead: read {resource}?table=NAME for a table's columns and indexes, and the bare \
         {resource} overview for its size (its max rowid costs a seek, not a count); narrow the \
         predicate to an indexed column or a rowid range; or read \
         {resource}?sql=EXPLAIN QUERY PLAN <statement> first to see whether it scans."
    )
}

pub(crate) async fn agent_sql_read(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    params: &[QueryParam],
) -> AdHocRead {
    let on_behalf_of = match (find_query_value(params, "sql"), request.run_id.as_deref()) {
        (Some(_), Some(run_id)) => Some(
            cairn_core_base::run_context::lookup_home_uri_routed(&orch.db, request)
                .await
                .unwrap_or_else(|_| format!("run {run_id}"))
                .into(),
        ),
        _ => None,
    };
    AdHocRead {
        bound: DB_SQL_READ_BOUND,
        on_behalf_of,
    }
}
