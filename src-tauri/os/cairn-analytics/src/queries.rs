use std::collections::{BTreeMap, HashMap, HashSet};

use cairn_db::turso::{params, Value};

use super::pricing::{Components, TieredUsage, ALIAS_GENERATIONS, LONG_PROMPT_TOKENS};
use super::tool_extract::{self, ToolInvocation};
use super::types::{Bucket, Scope, TimeRange, ToolBackfillSummary, TopTargetRow};
use cairn_db::models::Event;
use cairn_db::storage::events::history::archived_run_sql;
use cairn_db::storage::{DbResult, LocalDb, RowExt, TrackedConnection};

pub(crate) const BACKEND_EXPR: &str = "LOWER(COALESCE(s.backend, 'claude'))";

const RESULT_BILLING_BACKENDS: &[&str] = &["codex", "agy"];

pub(crate) fn billable_predicate() -> String {
    let backends = RESULT_BILLING_BACKENDS
        .iter()
        .map(|backend| format!("'{backend}'"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "e.parent_tool_use_id IS NULL
         AND (({BACKEND_EXPR} IN ({backends}) AND e.event_type LIKE 'result%')
           OR ({BACKEND_EXPR} NOT IN ({backends}) AND e.event_type = 'assistant'))"
    )
}

const BILLABLE_TOTAL: &str = "COALESCE(e.input_tokens, 0)
            + COALESCE(e.cache_create_tokens, 0)
            + COALESCE(e.cache_read_tokens, 0)
            + COALESCE(e.output_tokens, 0)";

// WHY: Turso raises on malformed JSON; the CASE guard short-circuits before extraction.
const SELECTED_MODEL: &str = "COALESCE(NULLIF(j.model, ''),
        CASE WHEN json_valid(j.selection)
            THEN NULLIF(json_extract(j.selection, '$.chosen.model'), '') END)";

fn alias_spellings() -> String {
    ALIAS_GENERATIONS
        .iter()
        .map(|(alias, _)| format!("'{alias}', '{alias}[1m]'"))
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn model_key_expr() -> String {
    let arms: String = ALIAS_GENERATIONS
        .iter()
        .map(|(alias, _)| {
            format!(
                "WHEN LOWER({SELECTED_MODEL}) IN ('{alias}', '{alias}[1m]')
                    THEN COALESCE(e.reported_model, '{alias}')\n"
            )
        })
        .collect();
    format!("(CASE {arms} ELSE COALESCE({SELECTED_MODEL}, e.reported_model) END)")
}

pub(crate) fn model_read_key(key: &str) -> String {
    let arms: String = ALIAS_GENERATIONS
        .iter()
        .map(|(alias, concrete)| {
            format!(
                "WHEN LOWER({key}) IN ('{concrete}', '{concrete}[1m]')
                    OR LOWER({key}) LIKE '{concrete}-________' THEN '{alias}'\n"
            )
        })
        .collect();
    format!("(CASE {arms} ELSE {key} END)")
}

fn rollup_model() -> String {
    model_read_key("tr.model")
}

pub fn reported_model_column(
    event_type: &str,
    parent_tool_use_id: Option<&str>,
    data: &str,
) -> Option<String> {
    let billing_shape = event_type == "assistant" || event_type.starts_with("result");
    if parent_tool_use_id.is_some() || !billing_shape {
        return None;
    }
    cairn_db::storage::events::columns::reported_model(data)
}

pub fn stamps_account(event_type: &str, cost_usd: Option<f64>) -> bool {
    event_type == "assistant" || event_type.starts_with("result") || cost_usd.is_some()
}

// WHY: Relaunches overwrite runs.account_id, so attribution must be frozen on each event.
pub fn event_account_sql(run_id_param: usize, stamp_param: usize) -> String {
    format!("CASE WHEN ?{stamp_param} THEN (SELECT account_id FROM runs WHERE id = ?{run_id_param}) END")
}

fn long_prompt_predicate() -> String {
    format!(
        "(COALESCE(e.input_tokens, 0) + COALESCE(e.cache_read_tokens, 0)
            + COALESCE(e.cache_create_tokens, 0)) > {LONG_PROMPT_TOKENS}"
    )
}

const USAGE_MEASURES: [(&str, &str); 8] = [
    ("input_tokens", "input"),
    ("cache_read_tokens", "cache_read"),
    ("cache_create_tokens", "cache_create"),
    ("output_tokens", "output"),
    ("long_input_tokens", "long_input"),
    ("long_cache_read_tokens", "long_cache_read"),
    ("long_cache_create_tokens", "long_cache_create"),
    ("long_output_tokens", "long_output"),
];

fn usage_select(item: impl Fn(&str, &str) -> String) -> String {
    USAGE_MEASURES
        .iter()
        .map(|(column, alias)| item(column, alias))
        .collect::<Vec<_>>()
        .join(",\n                   ")
}

fn unmetered_usage_select(source: &str) -> String {
    usage_select(|column, alias| {
        format!(
            "SUM(CASE WHEN {source}.exact_cost_count = 0 \
             THEN {source}.{column} ELSE 0 END) AS unmetered_{alias}"
        )
    })
}

fn unmetered_usage_columns(source: &str) -> String {
    usage_select(|_, alias| format!("{source}.unmetered_{alias}"))
}

pub(crate) fn usage_at(row: &impl RowExt, at: usize) -> DbResult<TieredUsage> {
    let col = |i: usize| row.i64(at + i);
    Ok(TieredUsage {
        all: Components {
            input: col(0)?,
            cache_read: col(1)?,
            cache_create: col(2)?,
            output: col(3)?,
        },
        long_prompt: Components {
            input: col(4)?,
            cache_read: col(5)?,
            cache_create: col(6)?,
            output: col(7)?,
        },
    })
}

fn needing_fold_sql(db: &LocalDb) -> String {
    format!(
        "SELECT g.run_id FROM (
            SELECT e.run_id AS run_id
            FROM events e
            LEFT JOIN token_rollup_runs w ON w.run_id = e.run_id
            WHERE (e.event_type = 'assistant' OR e.event_type LIKE 'result%' OR e.cost_usd IS NOT NULL)
            GROUP BY e.run_id
            HAVING MAX(e.created_at) > COALESCE(MAX(w.processed_through), -1)
        ) g
        WHERE NOT {archived}",
        archived = archived_run_sql(db, "g.run_id")
    )
}

const ROLLUP_SCOPE_RANGE: &str = "(?1 IS NULL OR tr.project_id = ?1)
        AND (?2 IS NULL OR tr.bucket_start >= ?2)
        AND (?3 IS NULL OR tr.bucket_start < ?3)";

const ROLLUP_COST_SCOPE_RANGE: &str = "(?4 IS NULL OR tr.project_id = ?4)
        AND (?5 IS NULL OR tr.bucket_start >= ?5)
        AND (?6 IS NULL OR tr.bucket_start < ?6)";

fn scope_range_params(scope: &Scope, range: &TimeRange) -> Vec<Value> {
    vec![
        scope.project_id.clone().map_or(Value::Null, Value::Text),
        range.start.map_or(Value::Null, Value::Integer),
        range.end.map_or(Value::Null, Value::Integer),
    ]
}

fn scope_range_params_doubled(scope: &Scope, range: &TimeRange) -> Vec<Value> {
    let mut params = scope_range_params(scope, range);
    params.extend(scope_range_params(scope, range));
    params
}

fn rollup_insert_sql() -> String {
    format!(
        "INSERT INTO token_rollup (
            id, bucket_start, project_id, run_id, session_id, job_id, node_name, model,
            agent_config_id, backend, input_tokens, cache_read_tokens,
            cache_create_tokens, output_tokens, thinking_tokens, billable_tokens,
            token_event_count, exact_cost, exact_cost_count, long_input_tokens,
            long_cache_read_tokens, long_cache_create_tokens, long_output_tokens,
            account_id
        )
        SELECT
            CAST((e.created_at / 3600) * 3600 AS TEXT) || ':' || e.run_id || ':' ||
                COALESCE(e.session_id, '') || ':' || COALESCE({model_key}, '') || ':' ||
                {backend} || ':' || COALESCE(j.agent_config_id, '') ||
                COALESCE(':' || e.account_id, '') AS id,
            (e.created_at / 3600) * 3600 AS bucket_start,
            COALESCE(r.project_id, j.project_id) AS project_id,
            e.run_id AS run_id,
            e.session_id AS session_id,
            COALESCE(r.job_id, s.job_id) AS job_id,
            j.node_name AS node_name,
            {model_key} AS model,
            j.agent_config_id AS agent_config_id,
            {backend} AS backend,
            SUM(CASE WHEN {billable} THEN COALESCE(e.input_tokens, 0) ELSE 0 END),
            SUM(CASE WHEN {billable} THEN COALESCE(e.cache_read_tokens, 0) ELSE 0 END),
            SUM(CASE WHEN {billable} THEN COALESCE(e.cache_create_tokens, 0) ELSE 0 END),
            SUM(CASE WHEN {billable} THEN COALESCE(e.output_tokens, 0) ELSE 0 END),
            SUM(CASE WHEN {billable} THEN COALESCE(e.thinking_tokens, 0) ELSE 0 END),
            SUM(CASE WHEN {billable} THEN {billable_total} ELSE 0 END),
            SUM(CASE WHEN {billable} THEN 1 ELSE 0 END) AS token_event_count,
            COALESCE(SUM(e.cost_usd), 0.0) AS exact_cost,
            SUM(CASE WHEN e.cost_usd IS NOT NULL THEN 1 ELSE 0 END) AS exact_cost_count,
            SUM(CASE WHEN {billable} AND {long} THEN COALESCE(e.input_tokens, 0) ELSE 0 END),
            SUM(CASE WHEN {billable} AND {long} THEN COALESCE(e.cache_read_tokens, 0) ELSE 0 END),
            SUM(CASE WHEN {billable} AND {long} THEN COALESCE(e.cache_create_tokens, 0) ELSE 0 END),
            SUM(CASE WHEN {billable} AND {long} THEN COALESCE(e.output_tokens, 0) ELSE 0 END),
            e.account_id AS account_id
        FROM events e
        LEFT JOIN runs r ON r.id = e.run_id
        LEFT JOIN sessions s ON s.id = e.session_id
        LEFT JOIN jobs j ON j.id = COALESCE(r.job_id, s.job_id)
        WHERE e.run_id = ?1
          AND (({billable}) OR e.cost_usd IS NOT NULL)
        GROUP BY (e.created_at / 3600) * 3600,
                 COALESCE(r.project_id, j.project_id),
                 e.run_id,
                 e.session_id,
                 COALESCE(r.job_id, s.job_id),
                 j.node_name,
                 {model_key},
                 j.agent_config_id,
                 {backend},
                 e.account_id",
        backend = BACKEND_EXPR,
        billable = billable_predicate(),
        billable_total = BILLABLE_TOTAL,
        long = long_prompt_predicate(),
        model_key = model_key_expr(),
    )
}

// WHY: The evictor marks before deleting; rechecking inside the fold write prevents a partial rebuild.
fn candidate_needs_fold_sql(db: &LocalDb) -> String {
    format!(
        "SELECT 1 FROM events e
        WHERE e.run_id = ?1
          AND (e.event_type = 'assistant' OR e.event_type LIKE 'result%' OR e.cost_usd IS NOT NULL)
          AND e.created_at > COALESCE(
              (SELECT w.processed_through FROM token_rollup_runs w WHERE w.run_id = ?1), -1)
          AND NOT {archived}
        LIMIT 1",
        archived = archived_run_sql(db, "?1")
    )
}

pub(crate) const FOLD_CHUNK_RUNS: usize = 50;

const FOLD_CHUNK_BUDGET: std::time::Duration = std::time::Duration::from_millis(200);

// WHY: Checkpoints need a gap with no open transactions between fold chunks.
const FOLD_CHUNK_PAUSE: std::time::Duration = std::time::Duration::from_millis(5);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct FoldProgress {
    pub candidates: usize,
    pub folded: usize,
    pub chunks: usize,
    pub widest_chunk: usize,
}

pub(crate) async fn fold_token_rollup(db: &LocalDb) -> DbResult<FoldProgress> {
    fold_token_rollup_chunks(db, None).await
}

pub(crate) async fn fold_token_rollup_chunks(
    db: &LocalDb,
    max_chunks: Option<usize>,
) -> DbResult<FoldProgress> {
    let candidates: std::sync::Arc<Vec<String>> = std::sync::Arc::new(
        db.query_all(needing_fold_sql(db), (), |row| row.text(0))
            .await?,
    );
    let mut progress = FoldProgress {
        candidates: candidates.len(),
        ..FoldProgress::default()
    };
    let statements = std::sync::Arc::new(FoldStatements {
        needs_fold: candidate_needs_fold_sql(db),
        insert: rollup_insert_sql(),
    });
    let mut next = 0;
    while next < candidates.len() {
        if max_chunks.is_some_and(|max| progress.chunks >= max) {
            return Ok(progress);
        }
        if progress.chunks > 0 {
            tokio::time::sleep(FOLD_CHUNK_PAUSE).await;
        }
        let (taken, folded) = fold_chunk(db, candidates.clone(), next, statements.clone()).await?;
        next += taken;
        progress.folded += folded;
        progress.chunks += 1;
        progress.widest_chunk = progress.widest_chunk.max(folded);
    }
    Ok(progress)
}

struct FoldStatements {
    needs_fold: String,
    insert: String,
}

async fn fold_chunk(
    db: &LocalDb,
    candidates: std::sync::Arc<Vec<String>>,
    start: usize,
    statements: std::sync::Arc<FoldStatements>,
) -> DbResult<(usize, usize)> {
    db.write(move |conn| {
        let candidates = candidates.clone();
        let statements = statements.clone();
        Box::pin(async move {
            let began = std::time::Instant::now();
            let now = chrono::Utc::now().timestamp();
            let (mut taken, mut folded) = (0, 0);
            for run_id in &candidates[start..] {
                if taken == FOLD_CHUNK_RUNS || (taken > 0 && began.elapsed() >= FOLD_CHUNK_BUDGET) {
                    break;
                }
                taken += 1;
                let needs_fold = conn
                    .query(&statements.needs_fold, params![run_id.as_str()])
                    .await?
                    .next()
                    .await?
                    .is_some();
                if !needs_fold {
                    continue;
                }
                conn.execute(
                    "DELETE FROM token_rollup WHERE run_id = ?1",
                    params![run_id.as_str()],
                )
                .await?;
                conn.execute(&statements.insert, params![run_id.as_str()])
                    .await?;
                conn.execute(
                    "INSERT INTO token_rollup_runs(run_id, processed_through, updated_at)
                     VALUES (
                        ?1,
                        COALESCE((SELECT MAX(e.created_at) FROM events e
                                  WHERE e.run_id = ?1
                                    AND (e.event_type = 'assistant'
                                         OR e.event_type LIKE 'result%'
                                         OR e.cost_usd IS NOT NULL)), -1),
                        ?2)
                     ON CONFLICT(run_id) DO UPDATE SET
                        processed_through = excluded.processed_through,
                        updated_at = excluded.updated_at",
                    params![run_id.as_str(), now],
                )
                .await?;
                folded += 1;
            }
            Ok((taken, folded))
        })
    })
    .await
}

fn report_keyed_runs_sql() -> String {
    format!(
        "SELECT r.id
        FROM runs r
        LEFT JOIN sessions s ON s.id = r.session_id
        JOIN jobs j ON j.id = COALESCE(r.job_id, s.job_id)
        WHERE r.id > ?1
          AND ({SELECTED_MODEL} IS NULL OR LOWER({SELECTED_MODEL}) IN ({spellings}))
        ORDER BY r.id",
        spellings = alias_spellings(),
    )
}

const REPORTED_MODEL_PAGE: i64 = 200;

pub(crate) async fn backfill_reported_models(db: &LocalDb) -> DbResult<()> {
    let through = db
        .query_one(
            "SELECT reported_models_through FROM analytics_rollup_backfill_state WHERE id = 1",
            (),
            |row| row.opt_text(0),
        )
        .await?
        .unwrap_or_default();
    let runs = db
        .query_all(report_keyed_runs_sql(), (through,), |row| row.text(0))
        .await?;
    let page_sql = format!(
        "SELECT {cols} FROM events
         WHERE run_id = ?1 AND sequence > ?2
           AND parent_tool_use_id IS NULL
           AND (event_type = 'assistant' OR event_type LIKE 'result%')
           AND reported_model IS NULL
         ORDER BY sequence
         LIMIT ?3",
        cols = cairn_db::storage::events::columns::EVENT_COLUMNS
    );
    for run_id in runs {
        let mut after = -1i64;
        loop {
            let page = db
                .query_all(
                    page_sql.clone(),
                    params![run_id.clone(), after, REPORTED_MODEL_PAGE],
                    cairn_db::storage::events::columns::event_from_row,
                )
                .await?;
            let Some(last) = page.last() else {
                break;
            };
            after = i64::from(last.sequence);
            let more = page.len() as i64 == REPORTED_MODEL_PAGE;
            let reported: Vec<(String, String)> = cairn_db::storage::reconstruct_events(db, page)
                .await
                .into_iter()
                .filter_map(|event| {
                    reported_model_column(
                        &event.event_type,
                        event.parent_tool_use_id.as_deref(),
                        &event.data,
                    )
                    .map(|model| (event.id, model))
                })
                .collect();
            if !reported.is_empty() {
                db.write(move |conn| {
                    let reported = reported.clone();
                    Box::pin(async move {
                        for (id, model) in &reported {
                            conn.execute(
                                "UPDATE events SET reported_model = ?1 WHERE id = ?2",
                                params![model.as_str(), id.as_str()],
                            )
                            .await?;
                        }
                        Ok(())
                    })
                })
                .await?;
            }
            if !more {
                break;
            }
        }
        db.execute(
            "UPDATE analytics_rollup_backfill_state SET reported_models_through = ?1 WHERE id = 1",
            (run_id,),
        )
        .await?;
    }
    Ok(())
}

fn token_rollup_event_upsert_sql() -> String {
    format!(
        "INSERT INTO token_rollup (
            id, bucket_start, project_id, run_id, session_id, job_id, node_name, model,
            agent_config_id, backend, input_tokens, cache_read_tokens,
            cache_create_tokens, output_tokens, thinking_tokens, billable_tokens,
            token_event_count, exact_cost, exact_cost_count, long_input_tokens,
            long_cache_read_tokens, long_cache_create_tokens, long_output_tokens,
            account_id
        )
        SELECT
            CAST((e.created_at / 3600) * 3600 AS TEXT) || ':' || e.run_id || ':' ||
                COALESCE(e.session_id, '') || ':' || COALESCE({model_key}, '') || ':' ||
                {backend} || ':' || COALESCE(j.agent_config_id, '') ||
                COALESCE(':' || e.account_id, '') AS id,
            (e.created_at / 3600) * 3600 AS bucket_start,
            COALESCE(r.project_id, j.project_id) AS project_id,
            e.run_id,
            e.session_id,
            COALESCE(r.job_id, s.job_id) AS job_id,
            j.node_name,
            {model_key},
            j.agent_config_id,
            {backend} AS backend,
            CASE WHEN {billable} THEN COALESCE(e.input_tokens, 0) ELSE 0 END,
            CASE WHEN {billable} THEN COALESCE(e.cache_read_tokens, 0) ELSE 0 END,
            CASE WHEN {billable} THEN COALESCE(e.cache_create_tokens, 0) ELSE 0 END,
            CASE WHEN {billable} THEN COALESCE(e.output_tokens, 0) ELSE 0 END,
            CASE WHEN {billable} THEN COALESCE(e.thinking_tokens, 0) ELSE 0 END,
            CASE WHEN {billable} THEN {billable_total} ELSE 0 END,
            CASE WHEN {billable} THEN 1 ELSE 0 END,
            COALESCE(e.cost_usd, 0.0),
            CASE WHEN e.cost_usd IS NOT NULL THEN 1 ELSE 0 END,
            CASE WHEN {billable} AND {long} THEN COALESCE(e.input_tokens, 0) ELSE 0 END,
            CASE WHEN {billable} AND {long} THEN COALESCE(e.cache_read_tokens, 0) ELSE 0 END,
            CASE WHEN {billable} AND {long} THEN COALESCE(e.cache_create_tokens, 0) ELSE 0 END,
            CASE WHEN {billable} AND {long} THEN COALESCE(e.output_tokens, 0) ELSE 0 END,
            e.account_id
        FROM events e
        LEFT JOIN runs r ON r.id = e.run_id
        LEFT JOIN sessions s ON s.id = e.session_id
        LEFT JOIN jobs j ON j.id = COALESCE(r.job_id, s.job_id)
        WHERE e.id = ?1
          AND (({billable}) OR e.cost_usd IS NOT NULL)
        ON CONFLICT(id) DO UPDATE SET
            input_tokens = input_tokens + excluded.input_tokens,
            cache_read_tokens = cache_read_tokens + excluded.cache_read_tokens,
            cache_create_tokens = cache_create_tokens + excluded.cache_create_tokens,
            output_tokens = output_tokens + excluded.output_tokens,
            thinking_tokens = thinking_tokens + excluded.thinking_tokens,
            billable_tokens = billable_tokens + excluded.billable_tokens,
            token_event_count = token_event_count + excluded.token_event_count,
            exact_cost = exact_cost + excluded.exact_cost,
            exact_cost_count = exact_cost_count + excluded.exact_cost_count,
            long_input_tokens = long_input_tokens + excluded.long_input_tokens,
            long_cache_read_tokens = long_cache_read_tokens + excluded.long_cache_read_tokens,
            long_cache_create_tokens =
                long_cache_create_tokens + excluded.long_cache_create_tokens,
            long_output_tokens = long_output_tokens + excluded.long_output_tokens",
        backend = BACKEND_EXPR,
        billable = billable_predicate(),
        billable_total = BILLABLE_TOTAL,
        long = long_prompt_predicate(),
        model_key = model_key_expr(),
    )
}

pub async fn maintain_rollups_on_insert(
    conn: &TrackedConnection,
    event_id: &str,
    run_id: &str,
    created_at: i64,
    event_type: &str,
    data: &str,
    cost_usd: Option<f64>,
) -> DbResult<()> {
    // WHY: Skip the rollup join on the common non-contributing insert path.
    if event_type == "assistant" || event_type.starts_with("result") || cost_usd.is_some() {
        conn.execute(&token_rollup_event_upsert_sql(), params![event_id])
            .await?;
    }
    if event_type == "assistant" || event_type == "tool_result" {
        maintain_tool_rollup_event(conn, event_id, run_id, created_at, event_type, data).await?;
    }
    Ok(())
}

async fn maintain_tool_rollup_event(
    conn: &TrackedConnection,
    event_id: &str,
    run_id: &str,
    created_at: i64,
    event_type: &str,
    data: &str,
) -> DbResult<()> {
    if event_type == "assistant" {
        for row in tool_extract::extract_event_invocations(event_id, run_id, created_at, data) {
            conn.execute(
                "INSERT OR REPLACE INTO tool_invocations
                    (id, event_id, tool_use_id, run_id, ts, verb, tool_name,
                     target_scheme, target_kind, target_path, is_error, result_ts,
                     call_repairs)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
                params![
                    row.id(),
                    row.event_id.as_str(),
                    row.tool_use_id.as_str(),
                    row.run_id.as_str(),
                    row.ts,
                    row.verb.as_str(),
                    row.tool_name.as_str(),
                    row.target_scheme.as_str(),
                    row.target_kind.as_str(),
                    row.target_path.as_deref(),
                    row.is_error as i64,
                    row.result_ts,
                    row.call_repairs.as_deref()
                ],
            )
            .await?;
        }
    } else if event_type == "tool_result" {
        if let Some(link) = tool_extract::tool_result_link(data) {
            let failure = link.failure.as_ref();
            conn.execute(
                TOOL_RESULT_UPDATE_SQL,
                params![
                    run_id,
                    link.tool_use_id.as_str(),
                    link.is_error as i64,
                    created_at,
                    failure.map(|failure| failure.excerpt.as_str()),
                    failure.map(|failure| failure.shape.as_str())
                ],
            )
            .await?;
        }
    }
    Ok(())
}

// WHY: Both tool analytics update triggers run inside the transcript write and must seek their buckets.
pub(crate) const TOOL_RESULT_UPDATE_SQL: &str = "UPDATE tool_invocations
     SET is_error = ?3, result_ts = ?4, error_excerpt = ?5, error_shape = ?6
     WHERE run_id = ?1 AND tool_use_id = ?2";

#[cfg(test)]
fn token_events_cte() -> String {
    format!(
        "\
metered_rows AS (
    SELECT e.run_id, e.session_id,
           (e.created_at / 3600) * 3600 AS hour_start,
           {model_key} AS model,
           LOWER(COALESCE(s.backend, 'claude')) AS backend,
           j.agent_config_id,
           COUNT(e.cost_usd) AS exact_cost_count
    FROM events e
    LEFT JOIN runs r ON r.id = e.run_id
    LEFT JOIN sessions s ON s.id = e.session_id
    LEFT JOIN jobs j ON j.id = COALESCE(r.job_id, s.job_id)
    WHERE e.cost_usd IS NOT NULL
    GROUP BY e.run_id, e.session_id, (e.created_at / 3600) * 3600,
             {model_key}, LOWER(COALESCE(s.backend, 'claude')), j.agent_config_id
),
token_events AS (
    SELECT
        e.run_id AS run_id,
        e.session_id AS session_id,
        e.created_at AS ts,
        COALESCE(r.project_id, j.project_id) AS project_id,
        j.id AS job_id,
        {model_read} AS model,
        j.node_name AS node_name,
        j.agent_config_id AS agent_config_id,
        LOWER(COALESCE(s.backend, 'claude')) AS backend,
        COALESCE(e.input_tokens, 0) + COALESCE(e.cache_create_tokens, 0)
            + COALESCE(e.cache_read_tokens, 0) + COALESCE(e.output_tokens, 0)
            AS billable_tokens,
        COALESCE(e.input_tokens, 0) AS input_tokens,
        COALESCE(e.cache_read_tokens, 0) AS cache_read_tokens,
        COALESCE(e.cache_create_tokens, 0) AS cache_create_tokens,
        COALESCE(e.output_tokens, 0) AS output_tokens,
        COALESCE(e.thinking_tokens, 0) AS thinking_tokens,
        CASE WHEN {long} THEN COALESCE(e.input_tokens, 0) ELSE 0 END AS long_input_tokens,
        CASE WHEN {long} THEN COALESCE(e.cache_read_tokens, 0) ELSE 0 END
            AS long_cache_read_tokens,
        CASE WHEN {long} THEN COALESCE(e.cache_create_tokens, 0) ELSE 0 END
            AS long_cache_create_tokens,
        CASE WHEN {long} THEN COALESCE(e.output_tokens, 0) ELSE 0 END AS long_output_tokens,
        COALESCE(metered.exact_cost_count, 0) AS exact_cost_count
    FROM events e
    LEFT JOIN runs r ON r.id = e.run_id
    LEFT JOIN sessions s ON s.id = e.session_id
    LEFT JOIN jobs j ON j.id = COALESCE(r.job_id, s.job_id)
    LEFT JOIN metered_rows metered
      ON metered.run_id = e.run_id
     AND metered.session_id IS e.session_id
     AND metered.hour_start = (e.created_at / 3600) * 3600
     AND metered.model IS ({model_key})
     AND metered.backend = LOWER(COALESCE(s.backend, 'claude'))
     AND metered.agent_config_id IS j.agent_config_id
    WHERE {billable}
)",
        long = long_prompt_predicate(),
        model_key = model_key_expr(),
        model_read = model_read_key(&model_key_expr()),
        billable = billable_predicate(),
    )
}

#[cfg(test)]
const SCOPE_RANGE: &str = "(?1 IS NULL OR te.project_id = ?1)
        AND (?2 IS NULL OR te.ts >= ?2)
        AND (?3 IS NULL OR te.ts < ?3)";

#[cfg(test)]
const COST_SCOPE_RANGE: &str = "(?4 IS NULL OR ce.project_id = ?4)
        AND (?5 IS NULL OR ce.ts >= ?5)
        AND (?6 IS NULL OR ce.ts < ?6)";

#[derive(Debug, Clone)]
pub(crate) struct SessionBucketRow {
    pub bucket_start: i64,
    pub avg_tokens: f64,
    pub session_count: i64,
}

pub(crate) async fn avg_tokens_per_session(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<SessionBucketRow>> {
    let bucket_expr = bucket.bucket_expr("session_day");
    let sql = format!(
        "WITH sessions_agg AS (
            SELECT tr.session_id AS session_id,
                   SUM(tr.billable_tokens) AS total,
                   MIN(tr.bucket_start) AS session_day
            FROM token_rollup tr
            WHERE tr.session_id IS NOT NULL AND tr.token_event_count > 0 AND {filter}
            GROUP BY tr.session_id
        )
        SELECT {bucket_expr} AS bucket_start,
               AVG(total) AS avg_tokens,
               COUNT(*) AS session_count
        FROM sessions_agg
        GROUP BY bucket_start
        ORDER BY bucket_start",
        filter = ROLLUP_SCOPE_RANGE,
    );
    db.query_all(sql, scope_range_params(scope, range), |row| {
        Ok(SessionBucketRow {
            bucket_start: row.i64(0)?,
            avg_tokens: row.opt_f64(1)?.unwrap_or(0.0),
            session_count: row.i64(2)?,
        })
    })
    .await
}

#[cfg(test)]
pub(crate) async fn avg_tokens_per_session_live(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<SessionBucketRow>> {
    let bucket_expr = bucket.bucket_expr("session_ts");
    let sql = format!(
        "WITH {cte},
        sessions_agg AS (
            SELECT te.session_id AS session_id,
                   SUM(te.billable_tokens) AS total,
                   MIN(te.ts) AS session_ts
            FROM token_events te
            WHERE te.session_id IS NOT NULL AND {filter}
            GROUP BY te.session_id
        )
        SELECT {bucket_expr} AS bucket_start,
               AVG(total) AS avg_tokens,
               COUNT(*) AS session_count
        FROM sessions_agg
        GROUP BY bucket_start
        ORDER BY bucket_start",
        cte = token_events_cte(),
        filter = SCOPE_RANGE,
    );
    db.query_all(sql, scope_range_params(scope, range), |row| {
        Ok(SessionBucketRow {
            bucket_start: row.i64(0)?,
            avg_tokens: row.opt_f64(1)?.unwrap_or(0.0),
            session_count: row.i64(2)?,
        })
    })
    .await
}

#[derive(Debug, Clone)]
pub(crate) struct LocRow {
    pub job_id: String,
    pub ts: i64,
    pub billable: i64,
    pub lines: i64,
    pub model: Option<String>,
    pub backend: String,
    pub node_name: Option<String>,
    #[cfg(test)]
    pub usage: TieredUsage,
    pub unmetered_usage: TieredUsage,
    pub exact_cost: f64,
    #[cfg(test)]
    pub exact_cost_count: i64,
}

fn loc_row(row: &impl RowExt) -> DbResult<LocRow> {
    Ok(LocRow {
        job_id: row.text(0)?,
        ts: row.i64(1)?,
        billable: row.i64(2)?,
        lines: row.i64(3)?,
        model: row.opt_text(4)?,
        node_name: row.opt_text(5)?,
        #[cfg(test)]
        usage: usage_at(row, 6)?,
        exact_cost: row.opt_f64(14)?.unwrap_or(0.0),
        #[cfg(test)]
        exact_cost_count: row.i64(15)?,
        unmetered_usage: usage_at(row, 16)?,
        backend: row.text(24)?,
    })
}

pub(crate) async fn tokens_per_loc(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
) -> DbResult<Vec<LocRow>> {
    let sql = format!(
        "WITH job_tokens AS (
            SELECT tr.job_id AS job_id,
                   SUM(tr.billable_tokens) AS billable,
                   {usage},
                   {unmetered_usage},
                   MAX({model}) AS model,
                   MAX(tr.node_name) AS node_name,
                   MAX(tr.backend) AS backend
            FROM token_rollup tr
            WHERE tr.job_id IS NOT NULL AND tr.token_event_count > 0
              AND (?1 IS NULL OR tr.project_id = ?1)
            GROUP BY tr.job_id
        ),
        job_cost AS (
            SELECT tr.job_id AS job_id,
                   SUM(tr.exact_cost) AS exact_cost,
                   SUM(tr.exact_cost_count) AS exact_cost_count
            FROM token_rollup tr
            WHERE tr.job_id IS NOT NULL AND tr.exact_cost_count > 0
            GROUP BY tr.job_id
        ),
        job_lines AS (
            SELECT job_id,
                   SUM(COALESCE(additions, 0) + COALESCE(deletions, 0)) AS lines
            FROM file_changes
            GROUP BY job_id
        )
        SELECT jt.job_id,
               mr.opened_at AS ts,
               jt.billable,
               CASE
                   WHEN (COALESCE(mr.additions, 0) + COALESCE(mr.deletions, 0)) > 0
                       THEN COALESCE(mr.additions, 0) + COALESCE(mr.deletions, 0)
                   ELSE COALESCE(jl.lines, 0)
               END AS lines_changed,
               jt.model,
               jt.node_name,
               {usage_cols},
               COALESCE(jc.exact_cost, 0.0),
               COALESCE(jc.exact_cost_count, 0),
               {unmetered_usage_cols},
               jt.backend
        FROM job_tokens jt
        JOIN merge_requests mr ON mr.job_id = jt.job_id
        LEFT JOIN job_lines jl ON jl.job_id = jt.job_id
        LEFT JOIN job_cost jc ON jc.job_id = jt.job_id
        WHERE (CASE
                   WHEN (COALESCE(mr.additions, 0) + COALESCE(mr.deletions, 0)) > 0
                       THEN COALESCE(mr.additions, 0) + COALESCE(mr.deletions, 0)
                   ELSE COALESCE(jl.lines, 0)
               END) > 0
          AND (?2 IS NULL OR mr.opened_at >= ?2)
          AND (?3 IS NULL OR mr.opened_at < ?3)
        ORDER BY mr.opened_at",
        usage = usage_select(|column, alias| format!("SUM(tr.{column}) AS {alias}")),
        unmetered_usage = unmetered_usage_select("tr"),
        usage_cols = usage_select(|_, alias| format!("jt.{alias}")),
        unmetered_usage_cols = unmetered_usage_columns("jt"),
        model = rollup_model(),
    );
    db.query_all(sql, scope_range_params(scope, range), loc_row)
        .await
}

#[cfg(test)]
pub(crate) async fn tokens_per_loc_live(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
) -> DbResult<Vec<LocRow>> {
    let sql = format!(
        "WITH {cte},
        job_cost AS (
            SELECT COALESCE(r.job_id, s.job_id) AS job_id,
                   SUM(e.cost_usd) AS exact_cost,
                   COUNT(e.cost_usd) AS exact_cost_count
            FROM events e
            LEFT JOIN runs r ON r.id = e.run_id
            LEFT JOIN sessions s ON s.id = e.session_id
            WHERE e.cost_usd IS NOT NULL
            GROUP BY COALESCE(r.job_id, s.job_id)
        ),
        job_tokens AS (
            SELECT te.job_id AS job_id,
                   SUM(te.billable_tokens) AS billable,
                   {usage},
                   {unmetered_usage},
                   MAX(te.model) AS model,
                   MAX(te.node_name) AS node_name,
                   MAX(te.backend) AS backend
            FROM token_events te
            WHERE te.job_id IS NOT NULL
              AND (?1 IS NULL OR te.project_id = ?1)
            GROUP BY te.job_id
        ),
        job_lines AS (
            SELECT job_id,
                   SUM(COALESCE(additions, 0) + COALESCE(deletions, 0)) AS lines
            FROM file_changes
            GROUP BY job_id
        )
        SELECT jt.job_id,
               mr.opened_at AS ts,
               jt.billable,
               CASE
                   WHEN (COALESCE(mr.additions, 0) + COALESCE(mr.deletions, 0)) > 0
                       THEN COALESCE(mr.additions, 0) + COALESCE(mr.deletions, 0)
                   ELSE COALESCE(jl.lines, 0)
               END AS lines_changed,
               jt.model,
               jt.node_name,
               {usage_cols},
               COALESCE(jc.exact_cost, 0.0),
               COALESCE(jc.exact_cost_count, 0),
               {unmetered_usage_cols},
               jt.backend
        FROM job_tokens jt
        JOIN merge_requests mr ON mr.job_id = jt.job_id
        LEFT JOIN job_lines jl ON jl.job_id = jt.job_id
        LEFT JOIN job_cost jc ON jc.job_id = jt.job_id
        WHERE (CASE
                   WHEN (COALESCE(mr.additions, 0) + COALESCE(mr.deletions, 0)) > 0
                       THEN COALESCE(mr.additions, 0) + COALESCE(mr.deletions, 0)
                   ELSE COALESCE(jl.lines, 0)
               END) > 0
          AND (?2 IS NULL OR mr.opened_at >= ?2)
          AND (?3 IS NULL OR mr.opened_at < ?3)
        ORDER BY mr.opened_at",
        cte = token_events_cte(),
        usage = usage_select(|column, alias| format!("SUM(te.{column}) AS {alias}")),
        unmetered_usage = unmetered_usage_select("te"),
        usage_cols = usage_select(|_, alias| format!("jt.{alias}")),
        unmetered_usage_cols = unmetered_usage_columns("jt"),
    );
    db.query_all(sql, scope_range_params(scope, range), loc_row)
        .await
}

#[derive(Debug, Clone)]
pub(crate) struct CostComponentRow {
    pub bucket_start: i64,
    pub model: Option<String>,
    pub backend: String,
    pub usage: TieredUsage,
    pub billable: i64,
    pub unmetered_usage: TieredUsage,
    pub exact_cost: f64,
    #[cfg(test)]
    pub exact_cost_count: i64,
}

fn cost_component_row(row: &impl RowExt) -> DbResult<CostComponentRow> {
    Ok(CostComponentRow {
        bucket_start: row.i64(0)?,
        model: row.opt_text(1)?,
        backend: row.text(2)?,
        usage: usage_at(row, 3)?,
        billable: row.i64(11)?,
        exact_cost: row.opt_f64(12)?.unwrap_or(0.0),
        #[cfg(test)]
        exact_cost_count: row.i64(13)?,
        unmetered_usage: usage_at(row, 14)?,
    })
}

pub(crate) async fn cost_components(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<CostComponentRow>> {
    let bucket_expr = bucket.bucket_expr("tr.bucket_start");
    let sql = format!(
        "WITH tok AS (
            SELECT {bucket_expr} AS bucket_start,
                   {model} AS model,
                   tr.backend AS backend,
                   {usage},
                   {unmetered_usage},
                   SUM(tr.billable_tokens) AS billable
            FROM token_rollup tr
            WHERE tr.token_event_count > 0 AND {filter}
            GROUP BY {bucket_expr}, {model}, tr.backend
        ),
        cost AS (
            SELECT {bucket_expr} AS bucket_start,
                   {model} AS model,
                   tr.backend AS backend,
                   SUM(tr.exact_cost) AS exact_cost,
                   SUM(tr.exact_cost_count) AS exact_count
            FROM token_rollup tr
            WHERE tr.exact_cost_count > 0 AND {cost_filter}
            GROUP BY {bucket_expr}, {model}, tr.backend
        )
        SELECT tok.bucket_start,
               tok.model,
               tok.backend,
               {usage_cols},
               tok.billable,
               COALESCE(cost.exact_cost, 0.0),
               COALESCE(cost.exact_count, 0),
               {unmetered_cols}
        FROM tok
        LEFT JOIN cost
            ON cost.bucket_start = tok.bucket_start
           AND IFNULL(cost.model, '') = IFNULL(tok.model, '')
           AND cost.backend = tok.backend
        ORDER BY tok.bucket_start",
        filter = ROLLUP_SCOPE_RANGE,
        cost_filter = ROLLUP_COST_SCOPE_RANGE,
        model = rollup_model(),
        usage = usage_select(|column, alias| format!("SUM(tr.{column}) AS {alias}")),
        usage_cols = usage_select(|_, alias| format!("tok.{alias}")),
        unmetered_usage = unmetered_usage_select("tr"),
        unmetered_cols = unmetered_usage_columns("tok"),
    );
    db.query_all(
        sql,
        scope_range_params_doubled(scope, range),
        cost_component_row,
    )
    .await
}

#[derive(Debug, Clone)]
pub(crate) struct JobCostComponentRow {
    pub bucket_start: i64,
    pub model: Option<String>,
    pub backend: String,
    pub job_id: Option<String>,
    pub unmetered_usage: TieredUsage,
    pub billable: i64,
    pub token_rows: i64,
    pub exact_cost: f64,
}

pub(crate) async fn cost_components_by_job(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<JobCostComponentRow>> {
    let bucket_expr = bucket.bucket_expr("tr.bucket_start");
    let sql = format!(
        "SELECT {bucket_expr} AS bucket_start,
                {model},
                tr.backend,
                tr.job_id,
                {usage},
                SUM(CASE WHEN tr.token_event_count > 0 THEN tr.billable_tokens ELSE 0 END),
                SUM(CASE WHEN tr.token_event_count > 0 THEN 1 ELSE 0 END),
                SUM(CASE WHEN tr.exact_cost_count > 0 THEN tr.exact_cost ELSE 0.0 END)
         FROM token_rollup tr
         WHERE (tr.token_event_count > 0 OR tr.exact_cost_count > 0) AND {filter}
         GROUP BY {bucket_expr}, {model}, tr.backend, tr.job_id
         ORDER BY 1",
        filter = ROLLUP_SCOPE_RANGE,
        model = rollup_model(),
        usage = unmetered_usage_select("tr"),
    );
    db.query_all(sql, scope_range_params(scope, range), |row| {
        Ok(JobCostComponentRow {
            bucket_start: row.i64(0)?,
            model: row.opt_text(1)?,
            backend: row.text(2)?,
            job_id: row.opt_text(3)?,
            unmetered_usage: usage_at(row, 4)?,
            billable: row.i64(12)?,
            token_rows: row.i64(13)?,
            exact_cost: row.opt_f64(14)?.unwrap_or(0.0),
        })
    })
    .await
}

#[cfg(test)]
pub(crate) async fn cost_components_live(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<CostComponentRow>> {
    let tok_bucket = bucket.bucket_expr("te.ts");
    let cost_bucket = bucket.bucket_expr("e.created_at");
    let sql = format!(
        "WITH {cte},
        cost_events AS (
            SELECT {cost_bucket} AS bucket_start,
                   {model_key} AS model,
                   LOWER(COALESCE(s.backend, 'claude')) AS backend,
                   COALESCE(r.project_id, j.project_id) AS project_id,
                   e.created_at AS ts,
                   e.cost_usd AS cost_usd
            FROM events e
            LEFT JOIN runs r ON r.id = e.run_id
            LEFT JOIN sessions s ON s.id = e.session_id
            LEFT JOIN jobs j ON j.id = COALESCE(r.job_id, s.job_id)
            WHERE e.cost_usd IS NOT NULL
        ),
        tok AS (
            SELECT {tok_bucket} AS bucket_start,
                   te.model AS model,
                   te.backend AS backend,
                   {usage},
                   {unmetered_usage},
                   SUM(te.billable_tokens) AS billable
            FROM token_events te
            WHERE {filter}
            GROUP BY bucket_start, te.model, te.backend
        ),
        cost AS (
            SELECT ce.bucket_start AS bucket_start,
                   ce.model AS model,
                   ce.backend AS backend,
                   SUM(ce.cost_usd) AS exact_cost,
                   COUNT(ce.cost_usd) AS exact_count
            FROM cost_events ce
            WHERE {cost_filter}
            GROUP BY ce.bucket_start, ce.model, ce.backend
        )
        SELECT tok.bucket_start,
               tok.model,
               tok.backend,
               {usage_cols},
               tok.billable,
               COALESCE(cost.exact_cost, 0.0),
               COALESCE(cost.exact_count, 0),
               {unmetered_cols}
        FROM tok
        LEFT JOIN cost
            ON cost.bucket_start = tok.bucket_start
           AND IFNULL(cost.model, '') = IFNULL(tok.model, '')
           AND cost.backend = tok.backend
        ORDER BY tok.bucket_start",
        cte = token_events_cte(),
        model_key = model_read_key(&model_key_expr()),
        filter = SCOPE_RANGE,
        cost_filter = COST_SCOPE_RANGE,
        usage = usage_select(|column, alias| format!("SUM(te.{column}) AS {alias}")),
        usage_cols = usage_select(|_, alias| format!("tok.{alias}")),
        unmetered_usage = unmetered_usage_select("te"),
        unmetered_cols = unmetered_usage_columns("tok"),
    );
    db.query_all(
        sql,
        scope_range_params_doubled(scope, range),
        cost_component_row,
    )
    .await
}

#[derive(Debug, Clone)]
pub(crate) struct ProviderModelComponentRow {
    pub model: Option<String>,
    #[cfg(test)]
    pub usage: TieredUsage,
    pub unmetered_usage: TieredUsage,
    pub billable: i64,
    pub runs: i64,
    pub exact_cost: f64,
    #[cfg(test)]
    pub exact_cost_count: i64,
}

fn provider_model_row(row: &impl RowExt) -> DbResult<ProviderModelComponentRow> {
    Ok(ProviderModelComponentRow {
        model: row.opt_text(0)?,
        #[cfg(test)]
        usage: usage_at(row, 1)?,
        billable: row.i64(9)?,
        runs: row.i64(10)?,
        exact_cost: row.opt_f64(11)?.unwrap_or(0.0),
        #[cfg(test)]
        exact_cost_count: row.i64(12)?,
        unmetered_usage: usage_at(row, 13)?,
    })
}

pub(crate) async fn provider_model_components(
    db: &LocalDb,
    backend: &str,
    scope: &Scope,
    range: &TimeRange,
) -> DbResult<Vec<ProviderModelComponentRow>> {
    let sql = format!(
        "WITH tok AS (
            SELECT {model} AS model,
                   tr.backend AS backend,
                   {usage},
                   {unmetered_usage},
                   SUM(tr.billable_tokens) AS billable,
                   COUNT(DISTINCT tr.run_id) AS runs
            FROM token_rollup tr
            WHERE tr.token_event_count > 0 AND tr.backend = ?7 AND {filter}
            GROUP BY {model}, tr.backend
        ),
        cost AS (
            SELECT {model} AS model,
                   tr.backend AS backend,
                   SUM(tr.exact_cost) AS exact_cost,
                   SUM(tr.exact_cost_count) AS exact_count
            FROM token_rollup tr
            WHERE tr.exact_cost_count > 0 AND tr.backend = ?7 AND {cost_filter}
            GROUP BY {model}, tr.backend
        )
        SELECT tok.model,
               {usage_cols},
               tok.billable,
               tok.runs,
               COALESCE(cost.exact_cost, 0.0),
               COALESCE(cost.exact_count, 0),
               {unmetered_usage_cols}
        FROM tok
        LEFT JOIN cost
            ON IFNULL(cost.model, '') = IFNULL(tok.model, '')
           AND cost.backend = tok.backend",
        filter = ROLLUP_SCOPE_RANGE,
        cost_filter = ROLLUP_COST_SCOPE_RANGE,
        model = rollup_model(),
        usage = usage_select(|column, alias| format!("SUM(tr.{column}) AS {alias}")),
        unmetered_usage = unmetered_usage_select("tr"),
        usage_cols = usage_select(|_, alias| format!("tok.{alias}")),
        unmetered_usage_cols = unmetered_usage_columns("tok"),
    );
    let mut params = scope_range_params_doubled(scope, range);
    params.push(Value::Text(backend.to_string()));
    db.query_all(sql, params, provider_model_row).await
}

#[cfg(test)]
pub(crate) async fn provider_model_components_live(
    db: &LocalDb,
    backend: &str,
    scope: &Scope,
    range: &TimeRange,
) -> DbResult<Vec<ProviderModelComponentRow>> {
    let sql = format!(
        "WITH {cte},
        cost_events AS (
            SELECT {model_key} AS model,
                   LOWER(COALESCE(s.backend, 'claude')) AS backend,
                   COALESCE(r.project_id, j.project_id) AS project_id,
                   e.created_at AS ts,
                   e.cost_usd AS cost_usd
            FROM events e
            LEFT JOIN runs r ON r.id = e.run_id
            LEFT JOIN sessions s ON s.id = e.session_id
            LEFT JOIN jobs j ON j.id = COALESCE(r.job_id, s.job_id)
            WHERE e.cost_usd IS NOT NULL
        ),
        tok AS (
            SELECT te.model AS model,
                   te.backend AS backend,
                   {usage},
                   {unmetered_usage},
                   SUM(te.billable_tokens) AS billable,
                   COUNT(DISTINCT te.run_id) AS runs
            FROM token_events te
            WHERE te.backend = ?7 AND {filter}
            GROUP BY te.model, te.backend
        ),
        cost AS (
            SELECT ce.model AS model,
                   ce.backend AS backend,
                   SUM(ce.cost_usd) AS exact_cost,
                   COUNT(ce.cost_usd) AS exact_count
            FROM cost_events ce
            WHERE ce.backend = ?7 AND {cost_filter}
            GROUP BY ce.model, ce.backend
        )
        SELECT tok.model,
               {usage_cols},
               tok.billable,
               tok.runs,
               COALESCE(cost.exact_cost, 0.0),
               COALESCE(cost.exact_count, 0),
               {unmetered_usage_cols}
        FROM tok
        LEFT JOIN cost
            ON IFNULL(cost.model, '') = IFNULL(tok.model, '')
           AND cost.backend = tok.backend",
        cte = token_events_cte(),
        model_key = model_read_key(&model_key_expr()),
        filter = SCOPE_RANGE,
        cost_filter = COST_SCOPE_RANGE,
        usage = usage_select(|column, alias| format!("SUM(te.{column}) AS {alias}")),
        unmetered_usage = unmetered_usage_select("te"),
        usage_cols = usage_select(|_, alias| format!("tok.{alias}")),
        unmetered_usage_cols = unmetered_usage_columns("tok"),
    );
    let mut params = scope_range_params_doubled(scope, range);
    params.push(Value::Text(backend.to_string()));
    db.query_all(sql, params, provider_model_row).await
}

#[derive(Debug, Clone)]
pub(crate) struct GranularRow {
    pub model: Option<String>,
    pub backend: String,
    pub agent_config_id: Option<String>,
    pub usage: TieredUsage,
    pub unmetered_usage: TieredUsage,
    pub thinking: i64,
    pub billable: i64,
    pub runs: i64,
    pub exact_cost: f64,
    #[cfg(test)]
    pub exact_cost_count: i64,
}

fn granular_row(row: &impl RowExt) -> DbResult<GranularRow> {
    Ok(GranularRow {
        model: row.opt_text(0)?,
        agent_config_id: row.opt_text(1)?,
        usage: usage_at(row, 2)?,
        thinking: row.i64(10)?,
        billable: row.i64(11)?,
        runs: row.i64(12)?,
        exact_cost: row.opt_f64(13)?.unwrap_or(0.0),
        #[cfg(test)]
        exact_cost_count: row.i64(14)?,
        unmetered_usage: usage_at(row, 15)?,
        backend: row.text(23)?,
    })
}

pub(crate) async fn economics_granular(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
) -> DbResult<Vec<GranularRow>> {
    let sql = format!(
        "WITH tok AS (
            SELECT {model} AS model,
                   tr.agent_config_id AS agent_config_id,
                   tr.backend AS backend,
                   {usage},
                   {unmetered_usage},
                   SUM(tr.thinking_tokens) AS thinking,
                   SUM(tr.billable_tokens) AS billable,
                   COUNT(DISTINCT tr.run_id) AS runs
            FROM token_rollup tr
            WHERE tr.token_event_count > 0 AND {filter}
            GROUP BY {model}, tr.agent_config_id, tr.backend
        ),
        cost AS (
            SELECT {model} AS model,
                   tr.agent_config_id AS agent_config_id,
                   tr.backend AS backend,
                   SUM(tr.exact_cost) AS exact_cost,
                   SUM(tr.exact_cost_count) AS exact_count
            FROM token_rollup tr
            WHERE tr.exact_cost_count > 0 AND {cost_filter}
            GROUP BY {model}, tr.agent_config_id, tr.backend
        )
        SELECT tok.model,
               tok.agent_config_id,
               {usage_cols},
               tok.thinking,
               tok.billable,
               tok.runs,
               COALESCE(cost.exact_cost, 0.0),
               COALESCE(cost.exact_count, 0),
               {unmetered_usage_cols},
               tok.backend
        FROM tok
        LEFT JOIN cost
            ON IFNULL(cost.model, '') = IFNULL(tok.model, '')
           AND IFNULL(cost.agent_config_id, '') = IFNULL(tok.agent_config_id, '')
           AND cost.backend = tok.backend",
        filter = ROLLUP_SCOPE_RANGE,
        cost_filter = ROLLUP_COST_SCOPE_RANGE,
        model = rollup_model(),
        usage = usage_select(|column, alias| format!("SUM(tr.{column}) AS {alias}")),
        unmetered_usage = unmetered_usage_select("tr"),
        usage_cols = usage_select(|_, alias| format!("tok.{alias}")),
        unmetered_usage_cols = unmetered_usage_columns("tok"),
    );
    db.query_all(sql, scope_range_params_doubled(scope, range), granular_row)
        .await
}

#[cfg(test)]
pub(crate) async fn economics_granular_live(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
) -> DbResult<Vec<GranularRow>> {
    let sql = format!(
        "WITH {cte},
        cost_events AS (
            SELECT {model_key} AS model,
                   j.agent_config_id AS agent_config_id,
                   LOWER(COALESCE(s.backend, 'claude')) AS backend,
                   COALESCE(r.project_id, j.project_id) AS project_id,
                   e.created_at AS ts,
                   e.cost_usd AS cost_usd
            FROM events e
            LEFT JOIN runs r ON r.id = e.run_id
            LEFT JOIN sessions s ON s.id = e.session_id
            LEFT JOIN jobs j ON j.id = COALESCE(r.job_id, s.job_id)
            WHERE e.cost_usd IS NOT NULL
        ),
        cost AS (
            SELECT ce.model AS model,
                   ce.agent_config_id AS agent_config_id,
                   ce.backend AS backend,
                   SUM(ce.cost_usd) AS exact_cost,
                   COUNT(ce.cost_usd) AS exact_cost_count
            FROM cost_events ce
            WHERE {cost_filter}
            GROUP BY ce.model, ce.agent_config_id, ce.backend
        ),
        tok AS (
            SELECT te.model AS model,
                   te.agent_config_id AS agent_config_id,
                   te.backend AS backend,
                   {usage},
                   {unmetered_usage},
                   SUM(te.thinking_tokens) AS thinking,
                   SUM(te.billable_tokens) AS billable,
                   COUNT(DISTINCT te.run_id) AS runs
            FROM token_events te
            WHERE {filter}
            GROUP BY te.model, te.agent_config_id, te.backend
        )
        SELECT tok.model,
               tok.agent_config_id,
               {usage_cols},
               tok.thinking,
               tok.billable,
               tok.runs,
               COALESCE(cost.exact_cost, 0.0),
               COALESCE(cost.exact_cost_count, 0),
               {unmetered_usage_cols},
               tok.backend
        FROM tok
        LEFT JOIN cost
            ON IFNULL(cost.model, '') = IFNULL(tok.model, '')
           AND IFNULL(cost.agent_config_id, '') = IFNULL(tok.agent_config_id, '')
           AND cost.backend = tok.backend",
        cte = token_events_cte(),
        model_key = model_read_key(&model_key_expr()),
        filter = SCOPE_RANGE,
        cost_filter = COST_SCOPE_RANGE,
        usage = usage_select(|column, alias| format!("SUM(te.{column}) AS {alias}")),
        unmetered_usage = unmetered_usage_select("te"),
        usage_cols = usage_select(|_, alias| format!("tok.{alias}")),
        unmetered_usage_cols = unmetered_usage_columns("tok"),
    );
    db.query_all(sql, scope_range_params_doubled(scope, range), granular_row)
        .await
}

const TOOL_ANALYTICS_SCOPE_RANGE: &str = "(?1 IS NULL OR ta.project_id = ?1)
        AND (?2 IS NULL OR ta.bucket_start >= ?2)
        AND (?3 IS NULL OR ta.bucket_start < ?3)";

const TOOL_JOIN: &str = "FROM tool_invocations ti
        LEFT JOIN runs r ON r.id = ti.run_id
        LEFT JOIN jobs j ON j.id = r.job_id";
const TOOL_SCOPE_RANGE: &str = "(?1 IS NULL OR COALESCE(r.project_id, j.project_id) = ?1)
        AND (?2 IS NULL OR ti.ts >= ?2)
        AND (?3 IS NULL OR ti.ts < ?3)";

fn tool_range_is_hour_aligned(range: &TimeRange) -> bool {
    range.start.is_none_or(|ts| ts.rem_euclid(3600) == 0)
        && range.end.is_none_or(|ts| ts.rem_euclid(3600) == 0)
}

pub(crate) async fn backfill_tool_invocations(db: &LocalDb) -> DbResult<ToolBackfillSummary> {
    backfill_tool_invocation_runs(db, runs_needing_backfill(db).await?).await
}

pub(crate) async fn reconcile_tool_invocation_results(
    db: &LocalDb,
) -> DbResult<ToolBackfillSummary> {
    backfill_tool_invocation_runs(db, runs_needing_result_reconcile(db).await?).await
}

const ERROR_TEXT_BACKFILL_WINDOW_S: i64 = 30 * 86_400;

pub(crate) async fn backfill_tool_error_text(db: &LocalDb) -> DbResult<ToolBackfillSummary> {
    let since = chrono::Utc::now().timestamp() - ERROR_TEXT_BACKFILL_WINDOW_S;
    backfill_tool_invocation_runs(db, runs_needing_error_text(db, since).await?).await
}

pub(crate) async fn backfill_tool_invocation_runs(
    db: &LocalDb,
    runs: Vec<String>,
) -> DbResult<ToolBackfillSummary> {
    let mut runs_processed = 0i64;
    let mut rows_written = 0i64;
    for run_id in runs {
        let events = load_run_events(db, &run_id).await?;
        let processed_through = events.iter().map(|e| e.created_at).max().unwrap_or(-1);
        let rows = tool_extract::extract_run_invocations(&events);
        let Some(written) = upsert_run_invocations(db, &run_id, &rows, processed_through).await?
        else {
            continue;
        };
        rows_written += written as i64;
        runs_processed += 1;
    }
    let total_indexed = db
        .query_opt_i64("SELECT COUNT(*) FROM tool_invocations", ())
        .await?
        .unwrap_or(0);
    Ok(ToolBackfillSummary {
        runs_processed,
        rows_written,
        total_indexed,
    })
}

async fn runs_needing_backfill(db: &LocalDb) -> DbResult<Vec<String>> {
    db.query_all(
        format!(
            "SELECT g.run_id FROM (
                SELECT e.run_id AS run_id
                FROM events e
                LEFT JOIN tool_invocation_runs w ON w.run_id = e.run_id
                WHERE e.event_type IN ('assistant', 'tool_result')
                GROUP BY e.run_id
                HAVING MAX(e.created_at) > COALESCE(MAX(w.processed_through), -1)
            ) g
            WHERE NOT {archived}",
            archived = archived_run_sql(db, "g.run_id")
        ),
        (),
        |row| row.text(0),
    )
    .await
}

async fn runs_needing_result_reconcile(db: &LocalDb) -> DbResult<Vec<String>> {
    db.query_all(
        format!(
            "SELECT g.run_id FROM (
                SELECT DISTINCT run_id
                FROM tool_invocations
                WHERE result_ts IS NULL AND tool_use_id IS NOT NULL
            ) g
            WHERE NOT {archived}",
            archived = archived_run_sql(db, "g.run_id")
        ),
        (),
        |row| row.text(0),
    )
    .await
}

async fn runs_needing_error_text(db: &LocalDb, since: i64) -> DbResult<Vec<String>> {
    db.query_all(
        format!(
            "SELECT g.run_id FROM (
                SELECT DISTINCT run_id
                FROM tool_invocations
                WHERE ts > ?1 AND is_error = 1 AND error_shape IS NULL
            ) g
            WHERE NOT {archived}",
            archived = archived_run_sql(db, "g.run_id")
        ),
        params![since],
        |row| row.text(0),
    )
    .await
}

async fn load_run_events(db: &LocalDb, run_id: &str) -> DbResult<Vec<Event>> {
    let run_id = run_id.to_string();
    let events = db
        .query_all(
            format!(
                "SELECT {cols} FROM events WHERE run_id = ?1 ORDER BY sequence ASC",
                cols = cairn_db::storage::events::columns::EVENT_COLUMNS
            ),
            params![run_id],
            cairn_db::storage::events::columns::event_from_row,
        )
        .await?;
    Ok(cairn_db::storage::reconstruct_events(db, events).await)
}

// WHY: Recheck inside the write: archival can drain the run after selection, and reinserting would double-count it.
async fn upsert_run_invocations(
    db: &LocalDb,
    run_id: &str,
    rows: &[ToolInvocation],
    processed_through: i64,
) -> DbResult<Option<u64>> {
    let rows = rows.to_vec();
    let run_id = run_id.to_string();
    let archived_sql = format!("SELECT 1 WHERE {}", archived_run_sql(db, "?1"));
    db.write(move |conn| {
        let rows = rows.clone();
        let run_id = run_id.clone();
        let archived_sql = archived_sql.clone();
        Box::pin(async move {
            if conn
                .query(&archived_sql, params![run_id.as_str()])
                .await?
                .next()
                .await?
                .is_some()
            {
                return Ok(None);
            }
            let mut count = 0u64;
            for row in &rows {
                conn.execute(
                    "INSERT INTO tool_invocations
                        (id, event_id, tool_use_id, run_id, ts, verb, tool_name,
                         target_scheme, target_kind, target_path, is_error, result_ts,
                         error_excerpt, error_shape, call_repairs)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
                     ON CONFLICT(id) DO UPDATE SET
                       is_error = excluded.is_error,
                       result_ts = excluded.result_ts,
                       error_excerpt = excluded.error_excerpt,
                       error_shape = excluded.error_shape,
                       call_repairs = excluded.call_repairs",
                    params![
                        row.id(),
                        row.event_id.as_str(),
                        row.tool_use_id.as_str(),
                        row.run_id.as_str(),
                        row.ts,
                        row.verb.as_str(),
                        row.tool_name.as_str(),
                        row.target_scheme.as_str(),
                        row.target_kind.as_str(),
                        row.target_path.as_deref(),
                        row.is_error as i64,
                        row.result_ts,
                        row.error_excerpt(),
                        row.error_shape(),
                        row.call_repairs.as_deref()
                    ],
                )
                .await?;
                count += 1;
            }
            let now = chrono::Utc::now().timestamp();
            conn.execute(
                "INSERT INTO tool_invocation_runs(run_id, processed_through, updated_at)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(run_id) DO UPDATE SET
                     processed_through = excluded.processed_through,
                     updated_at = excluded.updated_at",
                params![run_id.as_str(), processed_through, now],
            )
            .await?;
            Ok(Some(count))
        })
    })
    .await
}

pub(crate) struct ShapeCount {
    pub verb: String,
    pub scheme: String,
    pub kind: String,
    pub count: i64,
    pub error_count: i64,
}

pub(crate) async fn target_shapes(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
) -> DbResult<Vec<ShapeCount>> {
    if !tool_range_is_hour_aligned(range) {
        let sql = format!("SELECT ti.verb, ti.target_scheme, ti.target_kind, COUNT(*), SUM(ti.is_error) {TOOL_JOIN} WHERE {TOOL_SCOPE_RANGE} GROUP BY ti.verb, ti.target_scheme, ti.target_kind ORDER BY COUNT(*) DESC");
        return db
            .query_all(sql, scope_range_params(scope, range), |row| {
                Ok(ShapeCount {
                    verb: row.text(0)?,
                    scheme: row.text(1)?,
                    kind: row.text(2)?,
                    count: row.i64(3)?,
                    error_count: row.opt_i64(4)?.unwrap_or(0),
                })
            })
            .await;
    }
    let sql = format!(
        "SELECT ta.verb, ta.target_scheme, ta.target_kind,
                SUM(ta.invocation_count) AS c, SUM(ta.error_count) AS errors
        FROM tool_analytics_hourly ta
        WHERE {filter}
        GROUP BY ta.verb, ta.target_scheme, ta.target_kind
        ORDER BY c DESC",
        filter = TOOL_ANALYTICS_SCOPE_RANGE,
    );
    db.query_all(sql, scope_range_params(scope, range), |row| {
        Ok(ShapeCount {
            verb: row.text(0)?,
            scheme: row.text(1)?,
            kind: row.text(2)?,
            count: row.i64(3)?,
            error_count: row.opt_i64(4)?.unwrap_or(0),
        })
    })
    .await
}

pub(crate) async fn top_targets(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
) -> DbResult<Vec<TopTargetRow>> {
    if !tool_range_is_hour_aligned(range) {
        let sql = format!("SELECT ti.target_path, ti.target_scheme, COUNT(*), SUM(ti.is_error) {TOOL_JOIN} WHERE {TOOL_SCOPE_RANGE} AND ti.target_path IS NOT NULL GROUP BY ti.target_path, ti.target_scheme ORDER BY COUNT(*) DESC LIMIT 25");
        return db
            .query_all(sql, scope_range_params(scope, range), |row| {
                Ok(TopTargetRow {
                    target: row.text(0)?,
                    scheme: row.text(1)?,
                    count: row.i64(2)?,
                    error_count: row.opt_i64(3)?.unwrap_or(0),
                })
            })
            .await;
    }
    let sql = format!(
        "SELECT ta.target_path, ta.target_scheme,
                SUM(ta.invocation_count) AS c, SUM(ta.error_count) AS errors
        FROM tool_analytics_hourly ta
        WHERE {filter} AND ta.target_path IS NOT NULL
        GROUP BY ta.target_path, ta.target_scheme
        ORDER BY c DESC
        LIMIT 25",
        filter = TOOL_ANALYTICS_SCOPE_RANGE,
    );
    db.query_all(sql, scope_range_params(scope, range), |row| {
        Ok(TopTargetRow {
            target: row.text(0)?,
            scheme: row.text(1)?,
            count: row.i64(2)?,
            error_count: row.opt_i64(3)?.unwrap_or(0),
        })
    })
    .await
}

pub(crate) struct ToolSessionBucketRow {
    pub bucket_start: i64,
    pub avg_calls: f64,
    pub session_count: i64,
}

pub(crate) async fn tool_calls_per_session(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<ToolSessionBucketRow>> {
    if !tool_range_is_hour_aligned(range) {
        let bucket_expr = bucket.bucket_expr("session_ts");
        let sql = format!("WITH session_calls AS (SELECT r.session_id, COUNT(*) calls, MIN(ti.ts) session_ts {TOOL_JOIN} WHERE r.session_id IS NOT NULL AND {TOOL_SCOPE_RANGE} GROUP BY r.session_id) SELECT {bucket_expr}, AVG(calls), COUNT(*) FROM session_calls GROUP BY 1 ORDER BY 1");
        return db
            .query_all(sql, scope_range_params(scope, range), |row| {
                Ok(ToolSessionBucketRow {
                    bucket_start: row.i64(0)?,
                    avg_calls: row.opt_f64(1)?.unwrap_or(0.0),
                    session_count: row.i64(2)?,
                })
            })
            .await;
    }
    let bucket_expr = bucket.bucket_expr("session_ts");
    let sql = format!(
        "WITH session_calls AS (
            SELECT ta.session_id AS session_id,
                   SUM(ta.invocation_count) AS calls,
                   MIN(ta.bucket_start) AS session_ts
            FROM tool_analytics_hourly ta
            WHERE ta.session_id IS NOT NULL AND {filter}
            GROUP BY ta.session_id
        )
        SELECT {bucket_expr} AS bucket_start,
               AVG(calls) AS avg_calls,
               COUNT(*) AS session_count
        FROM session_calls
        GROUP BY bucket_start
        ORDER BY bucket_start",
        filter = TOOL_ANALYTICS_SCOPE_RANGE,
    );
    db.query_all(sql, scope_range_params(scope, range), |row| {
        Ok(ToolSessionBucketRow {
            bucket_start: row.i64(0)?,
            avg_calls: row.opt_f64(1)?.unwrap_or(0.0),
            session_count: row.i64(2)?,
        })
    })
    .await
}

pub(crate) struct ToolMixRow {
    pub bucket_start: i64,
    pub verb: String,
    pub count: i64,
}

pub(crate) async fn tool_mix(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<ToolMixRow>> {
    if !tool_range_is_hour_aligned(range) {
        let bucket_expr = bucket.bucket_expr("ti.ts");
        let sql = format!("SELECT {bucket_expr}, ti.verb, COUNT(*) {TOOL_JOIN} WHERE {TOOL_SCOPE_RANGE} GROUP BY 1, ti.verb ORDER BY 1");
        return db
            .query_all(sql, scope_range_params(scope, range), |row| {
                Ok(ToolMixRow {
                    bucket_start: row.i64(0)?,
                    verb: row.text(1)?,
                    count: row.i64(2)?,
                })
            })
            .await;
    }
    let bucket_expr = bucket.bucket_expr("ta.bucket_start");
    let sql = format!(
        "SELECT {bucket_expr} AS bucket_start, ta.verb, SUM(ta.invocation_count) AS c
        FROM tool_analytics_hourly ta
        WHERE {filter}
        GROUP BY bucket_start, ta.verb
        ORDER BY bucket_start",
        filter = TOOL_ANALYTICS_SCOPE_RANGE,
    );
    db.query_all(sql, scope_range_params(scope, range), |row| {
        Ok(ToolMixRow {
            bucket_start: row.i64(0)?,
            verb: row.text(1)?,
            count: row.i64(2)?,
        })
    })
    .await
}

const ACTIVITY_MINUTE_S: i64 = 60;

// WHY: Bounding span starts keeps the index seek proportional to the window, at the cost of older overlaps.
const TOOL_SPAN_LOOKBACK_S: i64 = 86_400;

// WHY: Concrete bounds let the engine seek minute_start even for an open-ended range.
fn activity_params(scope: &Scope, range: &TimeRange) -> Vec<Value> {
    vec![
        scope.project_id.clone().map_or(Value::Null, Value::Text),
        Value::Integer(range.start.unwrap_or(i64::MIN)),
        Value::Integer(range.end.unwrap_or(i64::MAX)),
    ]
}

#[derive(Debug, Clone)]
pub(crate) struct TimeCompositionRow {
    pub bucket_start: i64,
    pub active_s: i64,
    pub tool_s: i64,
    pub run_count: i64,
}

// WHY: The SQL interval join paired spans with minutes of unrelated runs at live scale.
pub(crate) async fn time_composition(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<TimeCompositionRow>> {
    let bucket_expr = bucket.bucket_expr("a.minute_start");
    let active_sql = if scope.project_id.is_some() {
        format!(
            "SELECT a.run_id, a.minute_start, {bucket_expr}
             FROM run_activity_minutes a
             LEFT JOIN runs r ON r.id = a.run_id
             LEFT JOIN jobs j ON j.id = r.job_id
             WHERE a.minute_start >= ?2 AND a.minute_start < ?3
               AND COALESCE(r.project_id, j.project_id) = ?1"
        )
    } else {
        format!(
            "SELECT a.run_id, a.minute_start, {bucket_expr}
             FROM run_activity_minutes a
             WHERE ?1 IS NULL AND a.minute_start >= ?2 AND a.minute_start < ?3"
        )
    };
    let active = db
        .query_all(active_sql, activity_params(scope, range), |row| {
            Ok((row.text(0)?, row.i64(1)?, row.i64(2)?))
        })
        .await?;
    if active.is_empty() {
        return Ok(Vec::new());
    }

    let mut run_index: HashMap<String, usize> = HashMap::new();
    let mut minute_slot: HashMap<(usize, i64), usize> = HashMap::with_capacity(active.len());
    let mut minutes: Vec<(i64, i64)> = Vec::with_capacity(active.len());
    let mut runs_per_bucket: BTreeMap<i64, HashSet<usize>> = BTreeMap::new();
    for (run_id, minute_start, bucket_start) in active {
        let next = run_index.len();
        let run = *run_index.entry(run_id).or_insert(next);
        minute_slot.insert((run, minute_start), minutes.len());
        minutes.push((bucket_start, 0));
        runs_per_bucket.entry(bucket_start).or_default().insert(run);
    }

    let spans = db
        .query_all(
            "SELECT run_id, ts, result_ts
             FROM tool_invocations
             WHERE ts >= ?2 AND ts < ?1 AND result_ts > ts",
            vec![
                Value::Integer(range.end.unwrap_or(i64::MAX)),
                Value::Integer(
                    range
                        .start
                        .map_or(i64::MIN, |start| start.saturating_sub(TOOL_SPAN_LOOKBACK_S)),
                ),
            ],
            |row| Ok((row.text(0)?, row.i64(1)?, row.i64(2)?)),
        )
        .await?;
    let first_window_minute = range.start.map_or(i64::MIN, |start| {
        start.div_euclid(ACTIVITY_MINUTE_S) * ACTIVITY_MINUTE_S
    });
    let window_end = range.end.unwrap_or(i64::MAX);
    for (run_id, ts, result_ts) in spans {
        let Some(&run) = run_index.get(&run_id) else {
            continue;
        };
        let mut minute =
            (ts.div_euclid(ACTIVITY_MINUTE_S) * ACTIVITY_MINUTE_S).max(first_window_minute);
        while minute < result_ts && minute < window_end {
            if let Some(&slot) = minute_slot.get(&(run, minute)) {
                let overlap = result_ts.min(minute + ACTIVITY_MINUTE_S) - ts.max(minute);
                let tool_s = &mut minutes[slot].1;
                *tool_s = (*tool_s + overlap).min(ACTIVITY_MINUTE_S);
            }
            minute += ACTIVITY_MINUTE_S;
        }
    }

    let mut totals: BTreeMap<i64, (i64, i64)> = BTreeMap::new();
    for (bucket_start, tool_s) in minutes {
        let total = totals.entry(bucket_start).or_default();
        total.0 += ACTIVITY_MINUTE_S;
        total.1 += tool_s;
    }
    Ok(totals
        .into_iter()
        .map(|(bucket_start, (active_s, tool_s))| TimeCompositionRow {
            bucket_start,
            active_s,
            tool_s,
            run_count: runs_per_bucket
                .get(&bucket_start)
                .map_or(0, |runs| runs.len() as i64),
        })
        .collect())
}

#[derive(Debug, Clone)]
pub(crate) struct ToolTimeMixRow {
    pub bucket_start: i64,
    pub verb: String,
    pub seconds: i64,
    pub count: i64,
}

pub(crate) async fn tool_time_mix(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<ToolTimeMixRow>> {
    if !tool_range_is_hour_aligned(range) {
        let bucket_expr = bucket.bucket_expr("ti.ts");
        let sql = format!("SELECT {bucket_expr}, ti.verb, SUM(ti.result_ts-ti.ts), COUNT(*) {TOOL_JOIN} WHERE {TOOL_SCOPE_RANGE} AND ti.result_ts IS NOT NULL AND ti.result_ts >= ti.ts GROUP BY 1, ti.verb ORDER BY 1");
        return db
            .query_all(sql, scope_range_params(scope, range), |row| {
                Ok(ToolTimeMixRow {
                    bucket_start: row.i64(0)?,
                    verb: row.text(1)?,
                    seconds: row.opt_i64(2)?.unwrap_or(0),
                    count: row.i64(3)?,
                })
            })
            .await;
    }
    let bucket_expr = bucket.bucket_expr("ta.bucket_start");
    let sql = format!(
        "SELECT {bucket_expr} AS bucket_start,
                ta.verb,
                SUM(ta.duration_sum_s) AS seconds,
                SUM(ta.duration_count) AS c
        FROM tool_analytics_hourly ta
        WHERE {filter}
          AND ta.duration_count > 0
        GROUP BY bucket_start, ta.verb
        ORDER BY bucket_start",
        filter = TOOL_ANALYTICS_SCOPE_RANGE,
    );
    db.query_all(sql, scope_range_params(scope, range), |row| {
        Ok(ToolTimeMixRow {
            bucket_start: row.i64(0)?,
            verb: row.text(1)?,
            seconds: row.opt_i64(2)?.unwrap_or(0),
            count: row.i64(3)?,
        })
    })
    .await
}

#[derive(Debug, Clone)]
pub(crate) struct CommandDurationQueryRow {
    pub verb: String,
    pub scheme: String,
    pub kind: String,
    pub target: Option<String>,
    pub count: i64,
    pub total_s: i64,
    pub avg_s: f64,
    pub max_s: i64,
    pub error_count: i64,
}

pub(crate) async fn command_durations(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    limit: i64,
) -> DbResult<Vec<CommandDurationQueryRow>> {
    if !tool_range_is_hour_aligned(range) {
        let sql = format!("SELECT ti.verb, ti.target_scheme, ti.target_kind, MIN(ti.target_path), COUNT(*), SUM(ti.result_ts-ti.ts), CAST(SUM(ti.result_ts-ti.ts) AS REAL)/COUNT(*), MAX(ti.result_ts-ti.ts), SUM(ti.is_error) {TOOL_JOIN} WHERE {TOOL_SCOPE_RANGE} AND ti.result_ts IS NOT NULL AND ti.result_ts >= ti.ts GROUP BY ti.verb, ti.target_scheme, ti.target_kind ORDER BY 6 DESC, 5 DESC LIMIT ?4");
        let mut params = scope_range_params(scope, range);
        params.push(Value::Integer(limit.max(1)));
        return db
            .query_all(sql, params, |row| {
                Ok(CommandDurationQueryRow {
                    verb: row.text(0)?,
                    scheme: row.text(1)?,
                    kind: row.text(2)?,
                    target: row.opt_text(3)?,
                    count: row.i64(4)?,
                    total_s: row.opt_i64(5)?.unwrap_or(0),
                    avg_s: row.opt_f64(6)?.unwrap_or(0.0),
                    max_s: row.opt_i64(7)?.unwrap_or(0),
                    error_count: row.opt_i64(8)?.unwrap_or(0),
                })
            })
            .await;
    }
    let sql = format!(
        "SELECT ta.verb,
                ta.target_scheme,
                ta.target_kind,
                MIN(ta.target_path) AS representative_target,
                SUM(ta.duration_count) AS c,
                SUM(ta.duration_sum_s) AS total_s,
                CAST(SUM(ta.duration_sum_s) AS REAL) / SUM(ta.duration_count) AS avg_s,
                MAX(ta.max_duration_s) AS max_s,
                SUM(ta.duration_error_count) AS errors
        FROM tool_analytics_hourly ta
        WHERE {filter}
          AND ta.duration_count > 0
        GROUP BY ta.verb, ta.target_scheme, ta.target_kind
        ORDER BY total_s DESC, c DESC
        LIMIT ?4",
        filter = TOOL_ANALYTICS_SCOPE_RANGE,
    );
    let mut params = scope_range_params(scope, range);
    params.push(Value::Integer(limit.max(1)));
    db.query_all(sql, params, |row| {
        Ok(CommandDurationQueryRow {
            verb: row.text(0)?,
            scheme: row.text(1)?,
            kind: row.text(2)?,
            target: row.opt_text(3)?,
            count: row.i64(4)?,
            total_s: row.opt_i64(5)?.unwrap_or(0),
            avg_s: row.opt_f64(6)?.unwrap_or(0.0),
            max_s: row.opt_i64(7)?.unwrap_or(0),
            error_count: row.opt_i64(8)?.unwrap_or(0),
        })
    })
    .await
}

#[derive(Debug, Clone)]
pub(crate) struct SessionDurationRow {
    pub bucket_start: i64,
    pub session_count: i64,
    pub avg_s: f64,
}

pub(crate) async fn session_durations(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<SessionDurationRow>> {
    let bucket_expr = bucket.bucket_expr("session_ts");
    let sql = format!(
        "WITH session_active AS (
            SELECT r.session_id AS session_id,
                   MIN(a.minute_start) AS session_ts,
                   COUNT(DISTINCT a.minute_start) * {minute} AS active_s
            FROM run_activity_minutes a
            JOIN runs r ON r.id = a.run_id
            LEFT JOIN jobs j ON j.id = r.job_id
            WHERE r.session_id IS NOT NULL
              AND a.minute_start >= ?2 AND a.minute_start < ?3
              AND (?1 IS NULL OR COALESCE(r.project_id, j.project_id) = ?1)
            GROUP BY r.session_id
        )
        SELECT {bucket_expr} AS bucket_start,
               COUNT(*) AS session_count,
               AVG(active_s) AS avg_s
        FROM session_active
        GROUP BY 1
        ORDER BY 1",
        minute = ACTIVITY_MINUTE_S,
    );
    db.query_all(sql, activity_params(scope, range), |row| {
        Ok(SessionDurationRow {
            bucket_start: row.i64(0)?,
            session_count: row.i64(1)?,
            avg_s: row.opt_f64(2)?.unwrap_or(0.0),
        })
    })
    .await
}

#[derive(Debug, Clone)]
pub(crate) struct TokenComponentRow {
    pub bucket_start: i64,
    pub input: i64,
    pub cache_read: i64,
    pub cache_create: i64,
    pub output: i64,
    pub thinking: i64,
}

pub(crate) async fn token_components(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<TokenComponentRow>> {
    let bucket_expr = bucket.bucket_expr("tr.bucket_start");
    let sql = format!(
        "SELECT {bucket_expr} AS bucket_start,
                SUM(tr.input_tokens),
                SUM(tr.cache_read_tokens),
                SUM(tr.cache_create_tokens),
                SUM(tr.output_tokens),
                SUM(tr.thinking_tokens)
        FROM token_rollup tr
        WHERE tr.token_event_count > 0 AND {filter}
        GROUP BY {bucket_expr}
        ORDER BY {bucket_expr}",
        filter = ROLLUP_SCOPE_RANGE,
    );
    db.query_all(sql, scope_range_params(scope, range), |row| {
        Ok(TokenComponentRow {
            bucket_start: row.i64(0)?,
            input: row.i64(1)?,
            cache_read: row.i64(2)?,
            cache_create: row.i64(3)?,
            output: row.i64(4)?,
            thinking: row.i64(5)?,
        })
    })
    .await
}

#[cfg(test)]
pub(crate) async fn token_components_live(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<TokenComponentRow>> {
    let bucket_expr = bucket.bucket_expr("te.ts");
    let sql = format!(
        "WITH {cte}
        SELECT {bucket_expr} AS bucket_start,
                SUM(te.input_tokens),
                SUM(te.cache_read_tokens),
                SUM(te.cache_create_tokens),
                SUM(te.output_tokens),
                SUM(te.thinking_tokens)
        FROM token_events te
        WHERE {filter}
        GROUP BY bucket_start
        ORDER BY bucket_start",
        cte = token_events_cte(),
        filter = SCOPE_RANGE,
    );
    db.query_all(sql, scope_range_params(scope, range), |row| {
        Ok(TokenComponentRow {
            bucket_start: row.i64(0)?,
            input: row.i64(1)?,
            cache_read: row.i64(2)?,
            cache_create: row.i64(3)?,
            output: row.i64(4)?,
            thinking: row.i64(5)?,
        })
    })
    .await
}

#[derive(Debug, Clone)]
pub(crate) struct ProjectCostComponentRow {
    pub project_id: String,
    pub project_name: String,
    pub model: Option<String>,
    pub backend: String,
    pub unmetered_usage: TieredUsage,
    pub billable: i64,
    pub exact_cost: f64,
}

pub(crate) async fn cost_by_project(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
) -> DbResult<Vec<ProjectCostComponentRow>> {
    let sql = format!(
        "WITH tok AS (
            SELECT tr.project_id AS project_id,
                   {model} AS model,
                   tr.backend AS backend,
                   {unmetered_usage},
                   SUM(tr.billable_tokens) AS billable
            FROM token_rollup tr
            WHERE tr.token_event_count > 0 AND tr.project_id IS NOT NULL AND {filter}
            GROUP BY tr.project_id, {model}, tr.backend
        ),
        cost AS (
            SELECT tr.project_id AS project_id,
                   {model} AS model,
                   tr.backend AS backend,
                   SUM(tr.exact_cost) AS exact_cost
            FROM token_rollup tr
            WHERE tr.exact_cost_count > 0 AND tr.project_id IS NOT NULL AND {cost_filter}
            GROUP BY tr.project_id, {model}, tr.backend
        )
        SELECT tok.project_id,
               COALESCE(p.name, tok.project_id) AS project_name,
               tok.model,
               tok.billable,
               COALESCE(cost.exact_cost, 0.0),
               {unmetered_usage_cols},
               tok.backend
        FROM tok
        LEFT JOIN cost
            ON cost.project_id = tok.project_id
           AND IFNULL(cost.model, '') = IFNULL(tok.model, '')
           AND cost.backend = tok.backend
        LEFT JOIN projects p ON p.id = tok.project_id
        ORDER BY tok.project_id",
        filter = ROLLUP_SCOPE_RANGE,
        cost_filter = ROLLUP_COST_SCOPE_RANGE,
        model = rollup_model(),
        unmetered_usage = unmetered_usage_select("tr"),
        unmetered_usage_cols = unmetered_usage_columns("tok"),
    );
    db.query_all(sql, scope_range_params_doubled(scope, range), |row| {
        Ok(ProjectCostComponentRow {
            project_id: row.text(0)?,
            project_name: row.text(1)?,
            model: row.opt_text(2)?,
            billable: row.i64(3)?,
            exact_cost: row.opt_f64(4)?.unwrap_or(0.0),
            unmetered_usage: usage_at(row, 5)?,
            backend: row.text(13)?,
        })
    })
    .await
}

#[derive(Debug, Clone)]
pub(crate) struct ToolErrorBucketRow {
    pub bucket_start: i64,
    pub total: i64,
    pub errors: i64,
}

pub(crate) async fn tool_error_rate(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<ToolErrorBucketRow>> {
    if !tool_range_is_hour_aligned(range) {
        let bucket_expr = bucket.bucket_expr("ti.ts");
        let sql = format!("SELECT {bucket_expr}, COUNT(*), SUM(ti.is_error) {TOOL_JOIN} WHERE {TOOL_SCOPE_RANGE} GROUP BY 1 ORDER BY 1");
        return db
            .query_all(sql, scope_range_params(scope, range), |row| {
                Ok(ToolErrorBucketRow {
                    bucket_start: row.i64(0)?,
                    total: row.i64(1)?,
                    errors: row.opt_i64(2)?.unwrap_or(0),
                })
            })
            .await;
    }
    let bucket_expr = bucket.bucket_expr("ta.bucket_start");
    let sql = format!(
        "SELECT {bucket_expr} AS bucket_start,
                SUM(ta.invocation_count) AS total,
                SUM(ta.error_count) AS errors
        FROM tool_analytics_hourly ta
        WHERE {filter}
        GROUP BY bucket_start
        ORDER BY bucket_start",
        filter = TOOL_ANALYTICS_SCOPE_RANGE,
    );
    db.query_all(sql, scope_range_params(scope, range), |row| {
        Ok(ToolErrorBucketRow {
            bucket_start: row.i64(0)?,
            total: row.i64(1)?,
            errors: row.opt_i64(2)?.unwrap_or(0),
        })
    })
    .await
}

#[derive(Debug, Clone)]
pub(crate) struct HeatmapBucketRow {
    pub day_of_week: i64,
    pub hour: i64,
    pub tokens: i64,
}

// WHY: Shift before extracting the weekday; UTC-hour flooring makes sub-hour offsets approximate.
pub(crate) async fn usage_heatmap(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    tz_offset_seconds: i64,
) -> DbResult<Vec<HeatmapBucketRow>> {
    let sql = format!(
        "SELECT CAST(strftime('%w', tr.bucket_start + ?4, 'unixepoch') AS INTEGER) AS dow,
                CAST(strftime('%H', tr.bucket_start + ?4, 'unixepoch') AS INTEGER) AS hour,
                SUM(tr.billable_tokens) AS tokens
        FROM token_rollup tr
        WHERE tr.token_event_count > 0 AND {filter}
        GROUP BY dow, hour
        ORDER BY dow, hour",
        filter = ROLLUP_SCOPE_RANGE,
    );
    let mut params = scope_range_params(scope, range);
    params.push(Value::Integer(tz_offset_seconds));
    db.query_all(sql, params, |row| {
        Ok(HeatmapBucketRow {
            day_of_week: row.i64(0)?,
            hour: row.i64(1)?,
            tokens: row.i64(2)?,
        })
    })
    .await
}

fn merged_pr_ctes() -> String {
    format!(
        "job_tokens AS (
        SELECT tr.job_id AS job_id,
               MAX({model}) AS model,
               MAX(tr.agent_config_id) AS agent_config_id,
               MAX(tr.backend) AS backend,
               {unmetered_usage},
               SUM(tr.billable_tokens) AS billable,
               SUM(tr.exact_cost) AS exact_cost
        FROM token_rollup tr
        WHERE tr.job_id IS NOT NULL AND tr.token_event_count > 0
          AND (?1 IS NULL OR tr.project_id = ?1)
        GROUP BY tr.job_id
    ),
    job_lines AS (
        SELECT job_id, SUM(COALESCE(additions, 0) + COALESCE(deletions, 0)) AS lines
        FROM file_changes GROUP BY job_id
    )",
        model = rollup_model(),
        unmetered_usage = unmetered_usage_select("tr"),
    )
}

fn merged_pr_unmetered_usage_sums() -> String {
    usage_select(|_, alias| format!("SUM(jt.unmetered_{alias})"))
}

const MERGED_PR_LINES_EXPR: &str = "CASE
        WHEN (COALESCE(mr.additions, 0) + COALESCE(mr.deletions, 0)) > 0
            THEN COALESCE(mr.additions, 0) + COALESCE(mr.deletions, 0)
        ELSE COALESCE(jl.lines, 0)
    END";

#[derive(Debug, Clone)]
pub(crate) struct MergedPrEconRow {
    pub model: Option<String>,
    pub backend: String,
    pub agent_config_id: Option<String>,
    pub pr_count: i64,
    pub billable: i64,
    pub exact_cost: f64,
    pub lines: i64,
    pub unmetered_usage: TieredUsage,
}

pub(crate) async fn merged_pr_economics_rows(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
) -> DbResult<Vec<MergedPrEconRow>> {
    let sql = format!(
        "WITH {ctes}
        SELECT jt.model, jt.agent_config_id,
               COUNT(*) AS pr_count,
               SUM(jt.billable),
               SUM(jt.exact_cost),
               SUM({lines}),
               {unmetered_usage},
               jt.backend
        FROM job_tokens jt
        JOIN merge_requests mr ON mr.job_id = jt.job_id
            AND mr.status = 'merged' AND mr.merged_at IS NOT NULL
        LEFT JOIN job_lines jl ON jl.job_id = jt.job_id
        WHERE (?2 IS NULL OR mr.merged_at >= ?2)
          AND (?3 IS NULL OR mr.merged_at < ?3)
        GROUP BY jt.model, jt.agent_config_id, jt.backend",
        ctes = merged_pr_ctes(),
        unmetered_usage = merged_pr_unmetered_usage_sums(),
        lines = MERGED_PR_LINES_EXPR,
    );
    db.query_all(sql, scope_range_params(scope, range), |row| {
        Ok(MergedPrEconRow {
            model: row.opt_text(0)?,
            agent_config_id: row.opt_text(1)?,
            pr_count: row.i64(2)?,
            billable: row.i64(3)?,
            exact_cost: row.opt_f64(4)?.unwrap_or(0.0),
            lines: row.opt_i64(5)?.unwrap_or(0),
            unmetered_usage: usage_at(row, 6)?,
            backend: row.text(14)?,
        })
    })
    .await
}

#[derive(Debug, Clone)]
pub(crate) struct PrCostTrendRow {
    pub bucket_start: i64,
    pub model: Option<String>,
    pub backend: String,
    pub pr_count: i64,
    pub billable: i64,
    pub exact_cost: f64,
    pub lines: i64,
    pub unmetered_usage: TieredUsage,
}

pub(crate) async fn merged_pr_cost_trend_rows(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<PrCostTrendRow>> {
    let bucket_expr = bucket.bucket_expr("mr.merged_at");
    let sql = format!(
        "WITH {ctes}
        SELECT {bucket_expr} AS bucket_start, jt.model,
               COUNT(*) AS pr_count,
               SUM(jt.billable),
               SUM(jt.exact_cost),
               SUM({lines}),
               {unmetered_usage},
               jt.backend
        FROM job_tokens jt
        JOIN merge_requests mr ON mr.job_id = jt.job_id
            AND mr.status = 'merged' AND mr.merged_at IS NOT NULL
        LEFT JOIN job_lines jl ON jl.job_id = jt.job_id
        WHERE (?2 IS NULL OR mr.merged_at >= ?2)
          AND (?3 IS NULL OR mr.merged_at < ?3)
        GROUP BY bucket_start, jt.model, jt.backend
        ORDER BY bucket_start",
        ctes = merged_pr_ctes(),
        unmetered_usage = merged_pr_unmetered_usage_sums(),
        lines = MERGED_PR_LINES_EXPR,
    );
    db.query_all(sql, scope_range_params(scope, range), |row| {
        Ok(PrCostTrendRow {
            bucket_start: row.i64(0)?,
            model: row.opt_text(1)?,
            pr_count: row.i64(2)?,
            billable: row.i64(3)?,
            exact_cost: row.opt_f64(4)?.unwrap_or(0.0),
            lines: row.opt_i64(5)?.unwrap_or(0),
            unmetered_usage: usage_at(row, 6)?,
            backend: row.text(14)?,
        })
    })
    .await
}

#[derive(Debug, Clone)]
pub(crate) struct LeadTimeRow {
    pub lead_seconds: i64,
    pub merged_at: i64,
}

pub(crate) async fn issue_lead_times(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
) -> DbResult<Vec<LeadTimeRow>> {
    let sql = "SELECT (MIN(mr.merged_at) - i.created_at) AS lead_seconds,
                      MIN(mr.merged_at) AS merged_at
        FROM issues i
        JOIN merge_requests mr ON mr.issue_id = i.id
            AND mr.status = 'merged' AND mr.merged_at IS NOT NULL
        WHERE i.created_at IS NOT NULL
          AND (?1 IS NULL OR i.project_id = ?1)
        GROUP BY i.id
        HAVING (MIN(mr.merged_at) - i.created_at) > 0
           AND (?2 IS NULL OR MIN(mr.merged_at) >= ?2)
           AND (?3 IS NULL OR MIN(mr.merged_at) < ?3)
        ORDER BY merged_at";
    db.query_all(sql, scope_range_params(scope, range), |row| {
        Ok(LeadTimeRow {
            lead_seconds: row.i64(0)?,
            merged_at: row.i64(1)?,
        })
    })
    .await
}
