//! SQL for Tier A token-economics analytics.
//!
//! Everything hangs off the [`token_events_cte`]: one row per top-level turn
//! event carrying its billable token total, broken out by component, with
//! project / model / role / backend joined in. Codex and Antigravity bill `result%` events;
//! Claude and OpenRouter bill `assistant` events. Every backend stores disjoint
//! token components and shares the same total formula.
//!
//! These functions return raw component aggregates; pricing and role
//! normalization happen in the parent module so the price table stays in one
//! place.

use std::collections::{BTreeMap, HashMap, HashSet};

use cairn_db::turso::{params, Value};

use super::pricing::{Components, TieredUsage, ALIAS_GENERATIONS, LONG_PROMPT_TOKENS};
use super::tool_extract::{self, ToolInvocation};
use super::types::{Bucket, Scope, TimeRange, ToolBackfillSummary, TopTargetRow};
use cairn_db::models::Event;
use cairn_db::storage::events::history::archived_run_sql;
use cairn_db::storage::{DbResult, LocalDb, RowExt, TrackedConnection};

// --- Tier A: token/cost rollup (incremental fold + read queries) ---
//
// The read paths aggregate the app-maintained `token_rollup` table -- one row
// per (UTC-hour x run x resolved dimensions) -- instead of rescanning the
// ~780k-row `events` table on every analytics page load. ONE hour-grain cache
// answers every time query: day/week/month floor an already-hour-floored epoch
// (exact, since an hour nests wholly inside its day/week/month), and the 24h
// window reads the rollup directly (`bucket_expr(Hour)` on an hour-floored
// column is the identity floor). The rollup is kept fresh on the live read path
// by per-event `maintain_rollups_on_insert` (hooked into the event-insert
// transaction); `fold_token_rollup` is the startup historical-backfill pass and
// an idempotent safety net, not a per-read call. Both mirror the
// tool-invocation rollup (migration 0067). The retained `*_live` event-scan queries further below are
// the `#[cfg(test)]` oracle the rollup is proven equal to -- no longer a
// production read path.

/// Backend resolved per event, mirroring `models::context_tokens`: backend
/// identity lives on `sessions.backend` (the vestigial `runs.backend` column was
/// dropped in migration 0081), defaulting to claude when no session resolves.
const BACKEND_EXPR: &str = "LOWER(COALESCE(s.backend, 'claude'))";

/// Backends whose disjoint per-turn usage is recorded on result events.
const RESULT_BILLING_BACKENDS: &[&str] = &["codex", "agy"];

/// A billable top-level turn event: not a sub-agent event, and the backend's
/// billing event type (result-billing backends use `result%`, others `assistant`).
fn billable_predicate() -> String {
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

/// The billable token total for one event. Persisted components are disjoint.
const BILLABLE_TOTAL: &str = "COALESCE(e.input_tokens, 0)
            + COALESCE(e.cache_create_tokens, 0)
            + COALESCE(e.cache_read_tokens, 0)
            + COALESCE(e.output_tokens, 0)";

/// The model an event's job selected: its launch fact (`jobs.model`), else the
/// model its stored selection chose, else NULL. `COALESCE` stops at its first
/// non-NULL argument, so the selection is parsed only for a job with no model;
/// the `CASE` guard is there because Turso's JSON functions raise on malformed
/// JSON instead of yielding NULL, and only `CASE` short-circuits.
const SELECTED_MODEL: &str = "COALESCE(NULLIF(j.model, ''),
        CASE WHEN json_valid(j.selection)
            THEN NULLIF(json_extract(j.selection, '$.chosen.model'), '') END)";

/// The SQL list of every spelling a selection names a bare Claude alias by,
/// lowercased: `'haiku', 'haiku[1m]', 'sonnet', ...`.
fn alias_spellings() -> String {
    ALIAS_GENERATIONS
        .iter()
        .map(|(alias, _)| format!("'{alias}', '{alias}[1m]'"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The stored `token_rollup.model` key: the model an event ran on, fixed when
/// the event is stored and true forever after.
///
/// A job that selected a concrete model keys by it whatever the provider
/// reported, the effective-model rule the context meter applies too: a router
/// pick such as `~deepseek/deepseek-flash-latest` is the operator's model
/// whatever served it. A job that selected a bare Claude alias in any spelling
/// (`fable`, `Opus`, `opus[1m]`) keys by the model the provider reported
/// serving the event (`events.reported_model`, `claude-fable-5-1`), because
/// which generation an alias runs is the CLI's choice and moves between
/// releases; only an event with no report keys as the lowercased alias. A job
/// that selected nothing keys by the report. A model nothing names stays NULL
/// (the chart's `unknown`).
///
/// The key never depends on which generation an alias means today, so moving
/// an alias never makes a stored key wrong. Merging the current generation's
/// id with its alias is a read-time concern ([`model_read_key`]).
fn model_key_expr() -> String {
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

/// The model a reader groups and prices the stored key `key` under: one key
/// per model, whichever way the usage named it. A key naming the generation a
/// Claude alias is priced as ([`ALIAS_GENERATIONS`]: `claude-opus-5-5`, with
/// `[1m]` or a date stamp) reads as that alias, so usage the provider reported
/// and usage with no report are one `opus` legend entry. Every other key reads
/// as itself: an older generation is another model at another price.
///
/// The fold only merges keys that cost the same, because an alias is priced as
/// exactly its current generation. Applied at read time, it follows an alias
/// move without re-pricing anything already stored: after `fable` moves to
/// 5.2, a `claude-fable-5-1` key stops reading as `fable` and keeps 5.1's price.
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

/// [`model_read_key`] over the rollup alias `tr`.
fn rollup_model() -> String {
    model_read_key("tr.model")
}

/// The `events.reported_model` value for an event about to be stored: the
/// model the provider reported serving it, for the top-level turn events the
/// rollup bills (`assistant`, or a backend's `result%`), and NULL for every
/// other event, which nothing keys by model. The transcript insert seam and
/// the historical backfill both write the column through this.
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

/// Whether the transcript insert seam stamps `events.account_id` on an event:
/// the events the token rollup reads (an `assistant` or `result%` turn event,
/// or one carrying a real cost), the same population the fold's watermark
/// counts.
pub fn stamps_account(event_type: &str, cost_usd: Option<f64>) -> bool {
    event_type == "assistant" || event_type.starts_with("result") || cost_usd.is_some()
}

/// The `events.account_id` value expression for the transcript insert seam,
/// given the bound run id and a bound [`stamps_account`] flag: the account the
/// run's current process was launched on, read in the insert itself.
/// `runs.account_id` is rewritten at each process launch, before that process
/// emits anything, so freezing it on the event is what keeps a run that
/// restarted onto another account attributed per event; a join from the
/// rollup to `runs.account_id` would give every earlier event the last
/// account.
pub fn event_account_sql(run_id_param: usize, stamp_param: usize) -> String {
    format!("CASE WHEN ?{stamp_param} THEN (SELECT account_id FROM runs WHERE id = ?{run_id_param}) END")
}

/// Whether one event's prompt (input + cache reads + cache writes) is over
/// [`LONG_PROMPT_TOKENS`], so a model with a long-prompt tier bills it there.
/// The threshold is the price table's; see `pricing`'s module doc.
fn long_prompt_predicate() -> String {
    format!(
        "(COALESCE(e.input_tokens, 0) + COALESCE(e.cache_read_tokens, 0)
            + COALESCE(e.cache_create_tokens, 0)) > {LONG_PROMPT_TOKENS}"
    )
}

/// The priced-usage measures as (`token_rollup` column, read alias), in the
/// order [`usage_at`] reads them: the four components, then the part of each
/// from long-prompt requests. The `token_events` test oracle carries the same
/// column names.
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

/// A comma-separated select list with one item per [`USAGE_MEASURES`] entry,
/// rendered from its (column, alias) pair.
fn usage_select(item: impl Fn(&str, &str) -> String) -> String {
    USAGE_MEASURES
        .iter()
        .map(|(column, alias)| item(column, alias))
        .collect::<Vec<_>>()
        .join(",\n                   ")
}

/// List-price eligibility is decided before grouping: a metered hourly rollup
/// row contributes no usage to this subset, even when only partly metered.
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

/// Read the [`USAGE_MEASURES`] columns, in order, starting at index `at`.
fn usage_at(row: &impl RowExt, at: usize) -> DbResult<TieredUsage> {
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

/// Runs whose newest rollup-relevant event (a billable token event for either
/// backend rule, or any event carrying a real `cost_usd`) is past the rollup
/// watermark, or which have never been folded.
///
/// An archived run is never a candidate. Its events leave the hot table after
/// its scope is marked ([`cairn_db::storage::history_pack::evict`]), so a fold
/// over what is left would replace its complete rollup with a partial one; its
/// rollup is kept as it stood when archived. The archive test is applied per
/// grouped run, a primary-key seek, never per event.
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

/// Scope/range predicate over the `token_rollup` alias `tr`. Bound params are
/// `?1` = project id, `?2` = start, `?3` = end; each NULL disables that filter.
/// The range filters the stored UTC-hour floor, so it matches the live per-event
/// scan exactly when the window start is hour-aligned -- which the analytics
/// range selector always is (see `AnalyticsSection`).
const ROLLUP_SCOPE_RANGE: &str = "(?1 IS NULL OR tr.project_id = ?1)
        AND (?2 IS NULL OR tr.bucket_start >= ?2)
        AND (?3 IS NULL OR tr.bucket_start < ?3)";

/// Sibling of [`ROLLUP_SCOPE_RANGE`] bound to params `?4`/`?5`/`?6` so the token
/// and cost scans can carry independent (identical) filters in one statement.
const ROLLUP_COST_SCOPE_RANGE: &str = "(?4 IS NULL OR tr.project_id = ?4)
        AND (?5 IS NULL OR tr.bucket_start >= ?5)
        AND (?6 IS NULL OR tr.bucket_start < ?6)";

/// Positional params for [`ROLLUP_SCOPE_RANGE`] (and the retained
/// `#[cfg(test)]` [`SCOPE_RANGE`] oracle, which has the same `?1..?3` shape).
fn scope_range_params(scope: &Scope, range: &TimeRange) -> Vec<Value> {
    vec![
        scope.project_id.clone().map_or(Value::Null, Value::Text),
        range.start.map_or(Value::Null, Value::Integer),
        range.end.map_or(Value::Null, Value::Integer),
    ]
}

/// `scope_range_params` repeated twice: `?1..?3` bind the token-side filter and
/// `?4..?6` bind the cost-side filter.
fn scope_range_params_doubled(scope: &Scope, range: &TimeRange) -> Vec<Value> {
    let mut params = scope_range_params(scope, range);
    params.extend(scope_range_params(scope, range));
    params
}

/// The per-run `INSERT ... SELECT` that folds one run's events into
/// `token_rollup`. Bound param `?1` is the run id. Token measures are gated on
/// the billable predicate; `exact_cost`/`exact_cost_count` range over every
/// event carrying a real `cost_usd` -- a broader population, since the metered
/// settlement event is not itself a billable token event. The synthetic `id`
/// is unique per grouped row because all of its components are functionally
/// determined by the run (fixed at `?1`) plus the grouped hour/session/model/
/// backend/agent/account dimensions. The account (`events.account_id`, frozen
/// on the event when it was stored) is appended only when present, so a row
/// of events stored before the column existed keeps its original id and stays
/// unattributed. The model dimension is the stored key ([`model_key_expr`]),
/// so it can differ between a run's events only when the job names no model or
/// an alias and the events report different ones. The `long_*`
/// measures repeat the four components over only the billable events whose own
/// prompt is long, which is what lets pricing bill each request at its
/// prompt-length tier after summing.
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

/// Whether one candidate run still needs a fold: it has a rollup-relevant event
/// past its watermark (the [`needing_fold_sql`] predicate, keyed to `?1`), and
/// is not archived. A fold chunk runs it inside its write transaction for each
/// of its candidates, so the write never re-walks every run. Being in the write
/// is what makes the archive test exact: the evictor marks a scope before it
/// deletes any of its rows, so a run this finds unmarked still has every event
/// hot, and one marked since the candidate read is skipped.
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

/// The most candidate runs one fold write transaction takes.
pub(crate) const FOLD_CHUNK_RUNS: usize = 50;

/// The rebuild work one fold write transaction does before it commits. The
/// budget is checked between runs, so a chunk always takes at least one run and
/// never splits one.
const FOLD_CHUNK_BUDGET: std::time::Duration = std::time::Duration::from_millis(200);

/// The pause between fold chunks: a moment with no fold transaction open, in
/// which the checkpoint (which needs zero open transactions) and other writers
/// get their turn.
const FOLD_CHUNK_PAUSE: std::time::Duration = std::time::Duration::from_millis(5);

/// What one [`fold_token_rollup_chunks`] call did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct FoldProgress {
    /// Runs the pooled read found needing a fold.
    pub candidates: usize,
    /// Runs re-derived (a candidate another fold already advanced is skipped).
    pub folded: usize,
    /// Write transactions committed.
    pub chunks: usize,
    /// The most runs one committed chunk re-derived.
    pub widest_chunk: usize,
}

/// Incrementally fold new events into `token_rollup`, watermark-gated per run.
///
/// Called once from the startup historical backfill (`run_historical_backfill`),
/// not on the read path: live read-path freshness comes from per-event
/// `maintain_rollups_on_insert`, and this batch fold is the historical catch-up
/// pass plus an idempotent safety net. `events` is append-only
/// and immutable, so the fold is forward-only: a run with new relevant events is
/// re-derived wholesale (delete-then-reinsert per run, idempotent), every other
/// run is skipped by its watermark.
pub(crate) async fn fold_token_rollup(db: &LocalDb) -> DbResult<FoldProgress> {
    fold_token_rollup_chunks(db, None).await
}

/// [`fold_token_rollup`], committing at most `max_chunks` chunks when given.
///
/// A pooled read enumerates the candidate runs; a warm rollup stops there. The
/// candidates are then folded in bounded write transactions (at most
/// [`FOLD_CHUNK_RUNS`] runs, closing early once [`FOLD_CHUNK_BUDGET`] of work is
/// done), each committing its runs' rows and watermarks together, with a pause
/// between chunks. Live event inserts upsert `token_rollup` meanwhile; a long
/// transaction over every run would conflict with one of them and retry from
/// the start forever, where a chunk that conflicts retries only its own runs.
///
/// Per-run atomicity is the invariant: a reader never sees a run's rows half
/// re-derived, and a run's rows always commit with its watermark, which is the
/// resume point. A fold stopped between chunks (a restart, or `max_chunks`)
/// leaves every run either folded and advanced or untouched, and the next fold
/// takes up the runs still past their watermark.
///
/// Concurrency: folds may race (startup, tests). Each chunk re-checks every one
/// of its candidates inside its write transaction ([`candidate_needs_fold_sql`]),
/// so a run another fold already advanced is skipped, never double-folded. A
/// run that turns dirty after the read is the next fold's.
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

/// The statements one fold reuses across its chunks.
struct FoldStatements {
    /// [`candidate_needs_fold_sql`].
    needs_fold: String,
    /// [`rollup_insert_sql`].
    insert: String,
}

/// One fold write transaction over the candidates from `start`: re-check each,
/// and delete, re-insert and advance the watermark of each that still needs it,
/// until [`FOLD_CHUNK_RUNS`] are taken or [`FOLD_CHUNK_BUDGET`] is spent.
/// Returns (candidates taken, runs folded).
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

/// Runs whose events key by the model the provider reported
/// ([`model_key_expr`]): their job selected no model, or a bare Claude alias.
/// Bound param `?1` is the pass's cursor: only runs ordered after it, in id
/// order.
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

/// Events read per page by [`backfill_reported_models`]: a long thread run has
/// thousands of turns, and each row carries its whole body.
const REPORTED_MODEL_PAGE: i64 = 200;

/// Fill `events.reported_model` on the billable events of report-keyed runs
/// ([`report_keyed_runs_sql`]) that were stored before the column existed, so
/// the fold that follows keys them by the generation that served them. An
/// archived event's `data` is only an envelope, so each page is read through
/// `reconstruct_events`. A one-time pass inside the historical backfill: live
/// events get the column from the insert seam.
///
/// The pass walks runs in id order and records the last run it finished in
/// `analytics_rollup_backfill_state.reported_models_through`, so a restart
/// before the backfill completes resumes after it. Without the cursor a rerun
/// would re-read and re-reconstruct every event it already examined and could
/// not attribute (an archived turn whose body names no model stays NULL
/// forever). Marking the backfill complete clears the cursor, so a migration
/// that reopens the backfill restarts the pass from the first run.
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

// --- Tier A: per-event incremental maintenance (hot insert path) ---

/// The single-event upsert that maintains `token_rollup` as each event lands.
///
/// The batch [`fold_token_rollup`] re-derives a whole run with a GROUP BY SUM;
/// this applies only THIS event's contribution to its one matching rollup row
/// (`ON CONFLICT(id) DO UPDATE` increments every measure), so the streaming path
/// stays O(1) in the event instead of O(run). It reuses the exact same backend
/// resolution, billable predicate, and billable total as the fold, so summing
/// the per-event increments is provably equal to the batch fold (the retained
/// `*_live` event-scan queries are the oracle that equality is tested against).
/// Bound param `?1` is the event id; the event is already inserted in the same
/// transaction, so this SELECT sees it.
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

/// Maintain both analytics rollups for one freshly-inserted event, inside the
/// event-insert transaction (see
/// `transcripts::stream_store::insert_event_conn`).
///
/// Idempotency comes from the caller gating this on a NEW row actually landing
/// (`count > 0`): a duplicate-id re-insert never re-applies the increment.
/// Tier A applies this event's token/cost contribution; Tier B indexes an
/// assistant event's tool uses or links a `tool_result`'s error. Both are O(1)
/// in the event. The conn already has the event row written, so Tier A's SELECT
/// by id sees it.
pub async fn maintain_rollups_on_insert(
    conn: &TrackedConnection,
    event_id: &str,
    run_id: &str,
    created_at: i64,
    event_type: &str,
    data: &str,
    cost_usd: Option<f64>,
) -> DbResult<()> {
    // Tier A: only billable token events (assistant / result%) or events
    // carrying a real cost contribute. The SELECT self-filters, but skipping the
    // join for the common non-contributing event keeps the hot path cheap.
    if event_type == "assistant" || event_type.starts_with("result") || cost_usd.is_some() {
        conn.execute(&token_rollup_event_upsert_sql(), params![event_id])
            .await?;
    }
    // Tier B: an assistant event's tool uses, or a tool_result's error link.
    if event_type == "assistant" || event_type == "tool_result" {
        maintain_tool_rollup_event(conn, event_id, run_id, created_at, event_type, data).await?;
    }
    Ok(())
}

/// Tier B per-event maintenance: index a single assistant event's tool uses
/// (`is_error = 0`), or update the matching row's `is_error` from a single
/// `tool_result` event. Shares `tool_extract`'s extraction/classification with
/// the run-level backfill, so the live rows match what a full re-backfill would
/// produce; the backfill remains the idempotent safety net that reconciles any
/// out-of-order results.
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
                     target_scheme, target_kind, target_path, is_error, result_ts)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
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
                    row.result_ts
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

/// Link a `tool_result` to its invocation. This statement fires both
/// `tool_analytics_*_update` triggers, inside the transcript writer's
/// transaction, once per tool result: their bodies must seek, never walk a
/// table (cairn/5907; `tool_result_update_seeks_its_buckets` pins the plan).
/// A failed result also records what it said (`tool_failure`); both columns
/// are NULL for a result that succeeded.
pub(crate) const TOOL_RESULT_UPDATE_SQL: &str = "UPDATE tool_invocations
     SET is_error = ?3, result_ts = ?4, error_excerpt = ?5, error_shape = ?6
     WHERE run_id = ?1 AND tool_use_id = ?2";

/// Retained event-scan CTE: the `#[cfg(test)]` oracle the rollup read queries are
/// proven equal to (no longer a production read path). One row per billable
/// top-level turn event, referenced as `te` by every `*_live` query.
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

/// Scope/range predicate over the `token_events` alias `te` (the `#[cfg(test)]`
/// oracle).
#[cfg(test)]
const SCOPE_RANGE: &str = "(?1 IS NULL OR te.project_id = ?1)
        AND (?2 IS NULL OR te.ts >= ?2)
        AND (?3 IS NULL OR te.ts < ?3)";

/// Scope/range predicate over the `cost_events` alias `ce` using `?4`/`?5`/`?6`
/// (the `#[cfg(test)]` oracle).
#[cfg(test)]
const COST_SCOPE_RANGE: &str = "(?4 IS NULL OR ce.project_id = ?4)
        AND (?5 IS NULL OR ce.ts >= ?5)
        AND (?6 IS NULL OR ce.ts < ?6)";

/// Per-session billable total bucketed by the session's first event time.
#[derive(Debug, Clone)]
pub(crate) struct SessionBucketRow {
    pub bucket_start: i64,
    pub avg_tokens: f64,
    pub session_count: i64,
}

/// Bucketing on `MIN(bucket_start)` equals bucketing on `MIN(ts)` because a UTC
/// hour nests wholly inside its day, week, and month, so the hour floor of the
/// earliest event shares the earliest event's day/week/month bucket.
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

/// Event-scan variant of [`avg_tokens_per_session`]: the `#[cfg(test)]` oracle
/// the rollup read is proven equal to (no longer a production path).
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

/// One PR-producing job: billable tokens, lines changed, and the token/cost
/// components needed to derive its real metered cost (for cost-per-line).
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
    /// Sum of real `events.cost_usd` for this job (0 when none reported).
    pub exact_cost: f64,
    /// Count of this job's events that carried a real `cost_usd`.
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
    // Lines shipped prefer GitHub-synced PR stats (`merge_requests.additions /
    // deletions`), but those are only populated when GitHub integration is
    // active and the PR has been fetched. Most local PR-producing jobs have NULL
    // there, so fall back to the always-present local `file_changes` rollup —
    // otherwise the metric silently drops every PR without fetched GH stats.
    //
    // No day range on `token_rollup` here: the range applies to `mr.opened_at`,
    // and a job's whole billable total is attributed to its merge request.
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

/// Event-scan oracle for [`tokens_per_loc`].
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

/// Token components for one (bucket, model, backend) group, plus any real
/// metered cost recorded on that group's events. For metered backends
/// (OpenRouter) the exact cost lands on the settlement event, which is a
/// different event than the billable token event but shares the same
/// (bucket, model, backend) group, so it is joined here rather than summed
/// inside the billable-token CTE.
#[derive(Debug, Clone)]
pub(crate) struct CostComponentRow {
    pub bucket_start: i64,
    pub model: Option<String>,
    pub backend: String,
    pub usage: TieredUsage,
    pub billable: i64,
    pub unmetered_usage: TieredUsage,
    /// Sum of real `events.cost_usd` for this group (0 when none reported).
    pub exact_cost: f64,
    /// Count retained for the event-scan parity oracle.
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

/// One job's share of a (bucket, model, backend) cost group: the rows
/// [`cost_components`] sums, split one level finer by `job_id`. The token-side
/// measures range over rows with billable tokens and the cost-side measures over
/// rows carrying a real cost, the same two populations the `tok` and `cost` CTEs
/// of [`cost_components`] filter on. A job that only settled a cost in a group
/// still appears (with zero tokens), because the group's exact sum includes it.
/// Pricing these rows so they sum to the card is `spend::price_job_rows`.
#[derive(Debug, Clone)]
pub(crate) struct JobCostComponentRow {
    pub bucket_start: i64,
    pub model: Option<String>,
    pub backend: String,
    pub job_id: Option<String>,
    pub unmetered_usage: TieredUsage,
    pub billable: i64,
    /// Rollup rows of this job in the group that carried billable tokens; a
    /// group with none across all its jobs is dropped, as the card drops it.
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

/// Event-scan variant of [`cost_components`]: the `#[cfg(test)]` oracle the
/// rollup read is proven equal to (no longer a production path).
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

/// Per-model token components for a single backend, plus any real metered cost
/// recorded on that model's events and the count of distinct runs. The
/// backend-scoped sibling of [`CostComponentRow`]: grouped by model only (no
/// time bucket), filtered to one backend, for the provider usage card.
#[derive(Debug, Clone)]
pub(crate) struct ProviderModelComponentRow {
    pub model: Option<String>,
    #[cfg(test)]
    pub usage: TieredUsage,
    pub unmetered_usage: TieredUsage,
    pub billable: i64,
    pub runs: i64,
    /// Sum of real `events.cost_usd` for this model (0 when none reported).
    pub exact_cost: f64,
    /// Count of events for this model that carried a real `cost_usd`.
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

/// Per-model billable token totals and real metered cost for one backend over a
/// scope/range. Mirrors [`cost_components`] (the exact-cost join lives on the
/// settlement event, a different event than the billable token event but the
/// same `(model, backend)` group) but collapses the time bucket and pins a
/// single backend via `?7`, reused across both CTE predicates.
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

/// Event-scan oracle for [`provider_model_components`].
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

/// Token components for one (model, role, backend) group. Aggregated into
/// by-model and by-role views in the parent module; each run maps to exactly
/// one such group, so summing `runs` across groups never double-counts.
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
    /// Real metered cost (`events.cost_usd`) for this group: the sum of every
    /// metered event whose (model, agent, backend) group also has billable
    /// tokens, independent of per-row time co-location. 0 when none reported.
    pub exact_cost: f64,
    /// Count of events contributing to `exact_cost`.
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
    // Exact costs are accumulated independently of token co-location, so a
    // settlement in another hour still contributes to its token-bearing group.
    // List pricing applies only to token rows whose original hourly rollup row
    // has no exact cost, before aggregation across model, role, and backend.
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

/// Event-scan oracle for [`economics_granular`].
///
/// Both sides sum exact costs independently per token-bearing
/// `(model, agent_config_id, backend)` group. The token-event CTE also preserves
/// each original hourly row's exact-cost coverage, so list-price eligibility
/// matches the rollup before aggregation.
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

// --- Tier B: tool-invocation rollup (backfill + read queries) ---

/// Dashboard ranges are UTC-hour aligned before crossing the API boundary, so
/// filtering the stored hour floor preserves the selected half-open window.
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

/// Run an idempotent incremental backfill of the tool-invocation rollup.
///
/// Off the event-insert hot path by design: it reconstructs each run's events
/// once (the same machinery behind `/chat`), extracts tool invocations, and
/// upserts them. A per-run watermark skips runs with no new events, so repeat
/// passes only touch active runs.
pub(crate) async fn backfill_tool_invocations(db: &LocalDb) -> DbResult<ToolBackfillSummary> {
    backfill_tool_invocation_runs(db, runs_needing_backfill(db).await?).await
}

/// Reconcile legacy tool invocation rows that were indexed before the result
/// timestamp linker existed or before startup was reopened to run it. This is a
/// one-time startup repair behind `analytics_rollup_backfill_state`: it targets
/// only runs already represented by NULL-result rows, then reuses the same
/// run-level extractor as the normal backfill so parseability and error
/// classification stay canonical.
pub(crate) async fn reconcile_tool_invocation_results(
    db: &LocalDb,
) -> DbResult<ToolBackfillSummary> {
    backfill_tool_invocation_runs(db, runs_needing_result_reconcile(db).await?).await
}

/// How far back [`backfill_tool_error_text`] reaches: 30 days.
const ERROR_TEXT_BACKFILL_WINDOW_S: i64 = 30 * 86_400;

/// Record the excerpt and shape of failed calls indexed before those columns
/// existed. A one-time startup repair behind
/// `analytics_rollup_backfill_state.tool_error_text_backfilled_at`: it
/// revisits only runs with a failed call in the last 30 days and no shape,
/// through the same run-level extractor as the normal backfill.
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

/// Run ids whose newest assistant/tool_result event is past the rollup
/// watermark (or which have never been processed). Archived runs are left out:
/// their reconciliation is complete and kept, and what remains of their hot
/// events mid-drain is not the run.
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

/// Runs with an invocation whose result was never linked, archived runs left
/// out: the drain deletes a run's events before its invocations, so for a while
/// an archived run has invocations and no events to link them from.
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

/// Runs with a failed invocation since `since` whose failure text was never
/// recorded, archived runs left out: their events, and so the text, are gone.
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

/// Write one run's reconciled invocations and advance its watermark, or `None`
/// when the run is archived and nothing is written.
///
/// The archive test is in the write because the candidate read is not: a run
/// marked after it was chosen has had its events, and then its invocations,
/// deleted, so `rows` would be a partial run. Writing them would put
/// invocations back into a drained run (and `tool_analytics_hourly`'s insert
/// trigger would count them a second time) and move the watermark back. The
/// evictor marks before it deletes, so a run this finds unmarked was read whole.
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
                         error_excerpt, error_shape)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
                     ON CONFLICT(id) DO UPDATE SET
                       is_error = excluded.is_error,
                       result_ts = excluded.result_ts,
                       error_excerpt = excluded.error_excerpt,
                       error_shape = excluded.error_shape",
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
                        row.error_shape()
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

/// Activity + error counts per target shape (verb × scheme × kind).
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

/// Average tool calls per session, bucketed by the session's first tool call.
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

/// Tool-call frequency by verb over time.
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

/// Seconds of one `run_activity_minutes` row.
const ACTIVITY_MINUTE_S: i64 = 60;

/// How far before the window a tool call may start and still have its overlap
/// with in-window active minutes counted. Bounding it keeps the tool side a
/// range seek on `tool_invocations.ts` proportional to the window; a call that
/// opened more than a day before the window loses only its in-window overlap.
const TOOL_SPAN_LOOKBACK_S: i64 = 86_400;

/// `?1` project scope, `?2`/`?3` the half-open window as concrete bounds (an
/// open side becomes the integer extreme), so the activity readers range-seek
/// `minute_start` instead of guarding each bound with `IS NULL OR`.
fn activity_params(scope: &Scope, range: &TimeRange) -> Vec<Value> {
    vec![
        scope.project_id.clone().map_or(Value::Null, Value::Text),
        Value::Integer(range.start.unwrap_or(i64::MIN)),
        Value::Integer(range.end.unwrap_or(i64::MAX)),
    ]
}

/// Agent time vs tool-execution time for one time bucket.
///
/// Agent time is minutes in which a run emitted model output
/// (`run_activity_minutes`), bucketed by when the work happened. Session
/// lifetime is deliberately absent: a parked or waiting run emits nothing, so
/// it adds nothing. Tool time is the part of each tool-call span that overlaps
/// an active minute of the same run, capped at the minute per (run, minute), so
/// a multi-hour question or watch counts only where the run was also producing
/// output and tool time can never exceed agent time.
#[derive(Debug, Clone)]
pub(crate) struct TimeCompositionRow {
    pub bucket_start: i64,
    pub active_s: i64,
    pub tool_s: i64,
    pub run_count: i64,
}

/// Reads the window's active minutes and its tool spans as two range reads and
/// intersects them here. Expressed as one SQL interval join, the engine paired
/// spans with minutes far beyond the run they share (tens of seconds for a day
/// at live scale); walking each span's minutes against a hash of the active
/// ones is linear in rows plus spanned minutes whatever the plan.
pub(crate) async fn time_composition(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<TimeCompositionRow>> {
    let bucket_expr = bucket.bucket_expr("a.minute_start");
    // The run/job join only resolves the project, so an unscoped read skips it.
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

    // Intern run ids so the per-minute index keys on integers.
    let mut run_index: HashMap<String, usize> = HashMap::new();
    // (run, minute_start) -> slot in `minutes`: (bucket_start, tool seconds).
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

    // No scope join: a span counts only against minutes of a run already in
    // `run_index`, which the active read scoped.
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

/// Tool-execution seconds by verb over time.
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

/// Slowest target shapes by total tool-execution time.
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

/// Average agent time per session: a session's minutes with model output
/// (`run_activity_minutes`, across its runs) in the selected range, bucketed by
/// its first active minute. Sessions with no model output in range are absent.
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

// --- New charts: token composition, cost-by-project, tool error rate, heatmap ---

/// Summed token components (input / cache-read / cache-create / output /
/// thinking) for one time bucket. Powers the stacked token-composition chart.
#[derive(Debug, Clone)]
pub(crate) struct TokenComponentRow {
    pub bucket_start: i64,
    pub input: i64,
    pub cache_read: i64,
    pub cache_create: i64,
    pub output: i64,
    pub thinking: i64,
}

/// Token components per time bucket from the hour-grain rollup, served directly
/// at every granularity (`bucket_expr(Hour)` on the hour-floored `bucket_start`
/// is the identity floor).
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

/// Event-scan variant of [`token_components`]: the `#[cfg(test)]` oracle the
/// rollup read is proven equal to (no longer a production path).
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

/// Per (project, model, backend) token components and real metered cost, with
/// the project's display name joined. Folded to per-project totals in the parent
/// module by adding exact costs to list-priced unmetered usage. Settlement cost lands
/// on a non-billable event in the same (project, model, backend) group, so it is
/// joined here exactly as [`cost_components`] does for its time buckets.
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

/// Tool-call volume and error count from the maintained hourly summary.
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

/// Total billable tokens for one (day-of-week, hour) cell, in the user's local
/// time. `day_of_week` is SQLite's `%w` (0 = Sunday); the frontend reorders to
/// Mon-Sun.
#[derive(Debug, Clone)]
pub(crate) struct HeatmapBucketRow {
    pub day_of_week: i64,
    pub hour: i64,
    pub tokens: i64,
}

/// Billable tokens summed per local-time day-of-week and hour, from the
/// hour-grain `token_rollup`.
///
/// SQLite's `strftime` is UTC-only, so `tz_offset_seconds` shifts each bucket
/// into the user's local time BEFORE the weekday/hour is extracted (`?4` carries
/// the offset). Applying the offset in-SQL — rather than shifting hours on the
/// frontend — keeps a late-night hour that crosses the UTC day boundary on its
/// correct local weekday.
///
/// Precision caveat: rollup buckets are UTC-hour-floored, so adding the tz offset
/// then extracting the local hour is EXACT for whole-hour offsets but APPROXIMATE
/// (it smears activity into an adjacent local hour, and can misplace the weekday
/// for an hour straddling local midnight) only for sub-hour offsets like +5:30 —
/// a deliberate speed/precision trade against the retired full-`ts` event scan.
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

// --- Delivery economics: normalized per merged PR shipped ---
//
// All three delivery queries hang off the same rollup-first skeleton: fold each
// job's `token_rollup` rows into one per-job row, join to its MERGED merge
// request, and prefer GitHub-synced PR line counts with a `file_changes`
// fallback. This mirrors `tokens_per_loc`'s per-PR shape, but aggregates by
// dimension (model/role) or by time so the output is normalized per PR rather
// than a raw per-PR list. The `mr.job_id = jobs.id` linkage is the REPAIRED
// column (migration 0095); no `action_runs` indirection lives in production SQL.

/// Per-job token/cost fold plus per-job line counts, shared by the merged-PR
/// economics and cost-trend queries. Bound param `?1` scopes the project (NULL
/// disables). `output` is an alias, not a keyword, matching `tokens_per_loc`.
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

/// Sum each job's unmetered usage components over a merged-PR group.
fn merged_pr_unmetered_usage_sums() -> String {
    usage_select(|_, alias| format!("SUM(jt.unmetered_{alias})"))
}

/// Lines shipped for a merged PR: GitHub-synced `additions + deletions` when
/// present, else the local `file_changes` rollup (`jl.lines`). Mirrors
/// `tokens_per_loc` so both delivery metrics agree on PR size.
const MERGED_PR_LINES_EXPR: &str = "CASE
        WHEN (COALESCE(mr.additions, 0) + COALESCE(mr.deletions, 0)) > 0
            THEN COALESCE(mr.additions, 0) + COALESCE(mr.deletions, 0)
        ELSE COALESCE(jl.lines, 0)
    END";

/// One (model, agent_config_id, backend) group's merged-PR delivery aggregate.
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

/// Merged-PR delivery economics grouped by (model, agent, backend). The parent
/// module re-aggregates into the by-model and by-role views and prices each
/// group. Range filters `mr.merged_at` (a PR's whole billable total is
/// attributed to it), so it counts PRs that MERGED in the window.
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

/// One (time bucket, model, backend) group's merged-PR delivery aggregate; the
/// parent module prices each and sums per bucket.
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

/// Merged-PR delivery aggregates bucketed on `mr.merged_at`, split per (model,
/// backend) so the parent can price each group before summing per bucket.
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

/// One merged issue's lead time and its first-merge timestamp.
#[derive(Debug, Clone)]
pub(crate) struct LeadTimeRow {
    pub lead_seconds: i64,
    pub merged_at: i64,
}

/// Lead time (issue creation -> FIRST merged PR) for every merged issue in the
/// window. One row per issue (`MIN(merged_at)` collapses issues with several
/// merged PRs to their first merge). Range filters that first merge, so an issue
/// counts in the bucket where its work first shipped. Not a rollup table, but a
/// bounded issue-count scan (thousands of rows), never the events firehose.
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
