use super::{DbError, DbResult, LocalDb, RowExt};
use crate::turso::{params, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogDedupe {
    Unique,
    Transition,
}

pub mod route_state {
    pub const PENDING: &str = "pending";
    pub const UNMATCHED: &str = "unmatched";
    pub const ROUTE_GENERATED: &str = "route_generated";
    pub const STALE: &str = "stale";
    pub const QUEUED: &str = "queued";
    pub const RUNNING: &str = "running";
    pub const DONE: &str = "done";
    pub const FAILED: &str = "failed";
    pub const INTERRUPTED: &str = "interrupted";
}

#[derive(Debug, Clone, PartialEq)]
pub struct NewFact {
    pub project_id: Option<String>,
    pub source: String,
    pub identity: String,
    pub record_ref: String,
    pub record_id: Option<String>,
    pub fields_json: String,
    pub summary: Option<String>,
    pub presence: String,
    pub actor_job_id: Option<String>,
    pub origin_principal_json: Option<String>,
    pub origin_appearance_json: Option<String>,
    pub route_provenance: Option<String>,
    pub minted_at: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FactRow {
    pub id: i64,
    pub project_id: Option<String>,
    pub source: String,
    pub identity: String,
    pub record_ref: String,
    pub record_id: Option<String>,
    pub fields_json: String,
    pub summary: Option<String>,
    pub presence: String,
    pub actor_job_id: Option<String>,
    pub origin_principal_json: Option<String>,
    pub origin_appearance_json: Option<String>,
    pub route_provenance: Option<String>,
    pub minted_at: i64,
    pub indexed_at: Option<i64>,
    pub route_state: String,
    pub route_note: Option<String>,
    pub wakes_json: Option<String>,
}

const COLUMNS: &str = "id,project_id,source,identity,record_ref,record_id,fields_json,summary,presence,actor_job_id,origin_principal_json,origin_appearance_json,route_provenance,minted_at,indexed_at,route_state,route_note,wakes_json";

fn from_row(row: &crate::turso::Row) -> DbResult<FactRow> {
    Ok(FactRow {
        id: row.i64(0)?,
        project_id: row.opt_text(1)?,
        source: row.text(2)?,
        identity: row.text(3)?,
        record_ref: row.text(4)?,
        record_id: row.opt_text(5)?,
        fields_json: row.text(6)?,
        summary: row.opt_text(7)?,
        presence: row.text(8)?,
        actor_job_id: row.opt_text(9)?,
        origin_principal_json: row.opt_text(10)?,
        origin_appearance_json: row.opt_text(11)?,
        route_provenance: row.opt_text(12)?,
        minted_at: row.i64(13)?,
        indexed_at: row.opt_i64(14)?,
        route_state: row.text(15)?,
        route_note: row.opt_text(16)?,
        wakes_json: row.opt_text(17)?,
    })
}

pub async fn insert_fact(db: &LocalDb, fact: NewFact, dedupe: LogDedupe) -> DbResult<Option<i64>> {
    let guard = match dedupe {
        LogDedupe::Unique => "NOT EXISTS (SELECT 1 FROM fact_log WHERE source=?2 AND identity=?3)",
        LogDedupe::Transition => "NOT EXISTS (SELECT 1 FROM fact_log WHERE id=(SELECT MAX(id) FROM fact_log WHERE source=?2 AND record_ref=?4) AND identity=?3)",
    };
    let sql = format!(
        "INSERT INTO fact_log (project_id,source,identity,record_ref,record_id,fields_json,summary,presence,actor_job_id,origin_principal_json,origin_appearance_json,route_provenance,minted_at) \
         SELECT ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13 WHERE {guard} RETURNING id"
    );
    db.write(move |conn| {
        let fact = fact.clone();
        let sql = sql.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    &sql,
                    params![
                        fact.project_id,
                        fact.source,
                        fact.identity,
                        fact.record_ref,
                        fact.record_id,
                        fact.fields_json,
                        fact.summary,
                        fact.presence,
                        fact.actor_job_id,
                        fact.origin_principal_json,
                        fact.origin_appearance_json,
                        fact.route_provenance,
                        fact.minted_at
                    ],
                )
                .await?;
            let id = match rows.next().await? {
                Some(row) => Some(row.i64(0)?),
                None => None,
            };
            Ok(id)
        })
    })
    .await
}

pub async fn claim_for_index(db: &LocalDb, now_ms: i64) -> DbResult<Option<FactRow>> {
    let sql = format!(
        "UPDATE fact_log SET indexed_at=?1 WHERE id=(SELECT MIN(id) FROM fact_log WHERE indexed_at IS NULL) AND indexed_at IS NULL RETURNING {COLUMNS}"
    );
    db.write(move |conn| {
        let sql = sql.clone();
        Box::pin(async move {
            let mut rows = conn.query(&sql, params![now_ms]).await?;
            match rows.next().await? {
                Some(row) => Ok(Some(from_row(&row)?)),
                None => Ok(None),
            }
        })
    })
    .await
}

pub async fn set_index_outcome(
    db: &LocalDb,
    id: i64,
    state: &str,
    note: Option<&str>,
    wakes_json: Option<&str>,
) -> DbResult<()> {
    db.execute(
        "UPDATE fact_log SET route_state=?2, route_note=?3, wakes_json=?4 WHERE id=?1",
        params![
            id,
            state.to_string(),
            note.map(str::to_owned),
            wakes_json.map(str::to_owned)
        ],
    )
    .await?;
    Ok(())
}

pub async fn claim_next_queued(db: &LocalDb, stale_before_ms: i64) -> DbResult<Option<FactRow>> {
    let sql = format!(
        "UPDATE fact_log SET route_state='running' WHERE id=(SELECT MIN(id) FROM fact_log WHERE route_state='queued') AND route_state='queued' RETURNING {COLUMNS}"
    );
    loop {
        let sql = sql.clone();
        let claimed = db
            .write(move |conn| {
                let sql = sql.clone();
                Box::pin(async move {
                    let mut rows = conn.query(&sql, ()).await?;
                    match rows.next().await? {
                        Some(row) => Ok(Some(from_row(&row)?)),
                        None => Ok(None),
                    }
                })
            })
            .await?;
        match claimed {
            Some(row) if row.minted_at < stale_before_ms => {
                finish(
                    db,
                    row.id,
                    route_state::STALE,
                    Some("older than max_dispatch_age when the route lane reached it"),
                )
                .await?;
            }
            other => return Ok(other),
        }
    }
}

pub async fn finish(db: &LocalDb, id: i64, state: &str, note: Option<&str>) -> DbResult<()> {
    db.execute(
        "UPDATE fact_log SET route_state=?2, route_note=?3 WHERE id=?1",
        params![id, state.to_string(), note.map(str::to_owned)],
    )
    .await?;
    Ok(())
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Recovery {
    pub interrupted: u64,
    pub stale: u64,
    pub reindexed: u64,
    pub requeued_wakes: u64,
    pub interrupted_firings: u64,
}

pub async fn recover_on_start(
    db: &LocalDb,
    now_ms: i64,
    stale_before_ms: i64,
) -> DbResult<Recovery> {
    let interrupted = db
        .execute(
            "UPDATE fact_log SET route_state='interrupted', route_note='the runner stopped while this row was dispatching' WHERE route_state='running'",
            (),
        )
        .await?;
    let interrupted_firings = super::route_firings::interrupt_delivering_firings(
        db,
        None,
        "the runner stopped during this delivery",
    )
    .await?;
    let stale = db
        .execute(
            "UPDATE fact_log SET route_state='stale', indexed_at=?1, route_note='older than max_dispatch_age when the runner started' WHERE indexed_at IS NULL AND minted_at<?2",
            params![now_ms, stale_before_ms],
        )
        .await?;
    let reindexed = db
        .execute(
            "UPDATE fact_log SET indexed_at=NULL WHERE indexed_at IS NOT NULL AND route_state='pending'",
            (),
        )
        .await?;
    let requeued_wakes = db
        .execute(
            "UPDATE fact_log_wakes SET delivered_at=NULL, delivered_action=NULL WHERE delivered_action='delivering'",
            (),
        )
        .await?;
    Ok(Recovery {
        interrupted,
        stale,
        reindexed,
        requeued_wakes,
        interrupted_firings,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FactScope {
    Project(String),
    Workspace,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FactFilter {
    pub scope: FactScope,
    pub source: Option<String>,
    pub since_ms: Option<i64>,
    pub from_id: Option<i64>,
    pub to_id: Option<i64>,
    pub limit: i64,
    pub offset: i64,
}

fn list_facts_query(filter: FactFilter, seek_time_window: bool) -> (String, Vec<Value>) {
    let project_scoped = matches!(filter.scope, FactScope::Project(_));
    let index = match (project_scoped, filter.source.is_some(), seek_time_window) {
        (_, _, true) => " INDEXED BY idx_fact_log_source_expiry",
        (true, true, false) => " INDEXED BY idx_fact_log_project_source_id",
        (false, true, false) => " INDEXED BY idx_fact_log_source_id",
        (true, false, false) => " INDEXED BY idx_fact_log_project",
        (false, false, false) => "",
    };
    let mut predicates = Vec::new();
    let mut values = Vec::new();
    if let FactScope::Project(project) = filter.scope {
        predicates.push("project_id=?");
        values.push(project.into());
    }
    if let Some(source) = filter.source {
        predicates.push("source=?");
        values.push(source.into());
    }
    for (value, predicate) in [
        (filter.since_ms, "minted_at>=?"),
        (filter.from_id, "id>=?"),
        (filter.to_id, "id<=?"),
    ] {
        if let Some(value) = value {
            predicates.push(predicate);
            values.push(value.into());
        }
    }
    let where_clause = if predicates.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", predicates.join(" AND "))
    };
    values.push(filter.limit.into());
    values.push(filter.offset.into());
    (
        format!(
            "SELECT {COLUMNS} FROM fact_log{index}{where_clause} ORDER BY id DESC LIMIT ? OFFSET ?"
        ),
        values,
    )
}

pub async fn list_facts(db: &LocalDb, filter: FactFilter) -> DbResult<Vec<FactRow>> {
    let seek_time_window = filter.source.is_some() && filter.since_ms.is_some();
    if let Some(since) = filter.since_ms.filter(|_| seek_time_window) {
        let offset = filter.offset.max(0);
        let page_end = offset.saturating_add(filter.limit);
        const MAX_PREFIX_SLACK: i64 = 128;
        if filter.limit > 0 {
            let limit = page_end.saturating_add(page_end.min(MAX_PREFIX_SLACK));
            let (sql, values) = list_facts_query(
                FactFilter {
                    since_ms: None,
                    limit,
                    offset: 0,
                    ..filter.clone()
                },
                false,
            );
            let mut rows = db.query_all(sql, values, from_row).await?;
            let exhausted = rows.len() < limit as usize;
            rows.retain(|row| row.minted_at >= since);
            if exhausted || rows.len() >= page_end as usize {
                return Ok(rows
                    .into_iter()
                    .skip(offset as usize)
                    .take(filter.limit as usize)
                    .collect());
            }
        }
    }
    let (sql, values) = list_facts_query(filter, seek_time_window);
    db.query_all(sql, values, from_row).await
}

pub async fn list_facts_after(
    db: &LocalDb,
    source: &str,
    after_id: i64,
    limit: i64,
) -> DbResult<Vec<FactRow>> {
    db.query_all(
        format!("SELECT {COLUMNS} FROM fact_log WHERE source=?1 AND id>?2 ORDER BY id LIMIT ?3"),
        (source.to_string(), after_id, limit),
        from_row,
    )
    .await
}

pub async fn list_all_facts_after(
    db: &LocalDb,
    after_id: i64,
    limit: i64,
) -> DbResult<Vec<FactRow>> {
    db.query_all(
        format!("SELECT {COLUMNS} FROM fact_log WHERE id>?1 ORDER BY id LIMIT ?2"),
        (after_id, limit),
        from_row,
    )
    .await
}

pub async fn get_fact(db: &LocalDb, id: i64) -> DbResult<Option<FactRow>> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM fact_log WHERE id=?1"),
        (id,),
        from_row,
    )
    .await
}

fn source_access(scope: &FactScope) -> (&'static str, &'static str, Vec<Value>) {
    match scope {
        FactScope::Workspace => ("idx_fact_log_source_id", "", Vec::new()),
        FactScope::Project(project) => (
            "idx_fact_log_project_source_id",
            "project_id=?1 AND ",
            vec![project.clone().into()],
        ),
    }
}

fn source_walk(index: &str, scope: &str) -> String {
    format!(
        "WITH RECURSIVE sources(key) AS (
            SELECT (SELECT source FROM fact_log INDEXED BY {index}
                    WHERE {scope}source >= '' ORDER BY source LIMIT 1)
            UNION ALL
            SELECT (SELECT source FROM fact_log INDEXED BY {index}
                    WHERE {scope}source > sources.key ORDER BY source LIMIT 1)
            FROM sources WHERE sources.key IS NOT NULL
        )"
    )
}

fn latest_per_source_query(scope: &FactScope) -> (String, Vec<Value>) {
    let (index, scope, values) = source_access(scope);
    let walk = source_walk(index, scope);
    (
        format!(
            "{walk}
             SELECT {COLUMNS} FROM fact_log WHERE id IN (
                 SELECT (SELECT id FROM fact_log INDEXED BY {index}
                         WHERE {scope}source=sources.key AND route_provenance IS NULL
                         ORDER BY id DESC LIMIT 1)
                 FROM sources WHERE sources.key IS NOT NULL
             ) ORDER BY minted_at DESC, source"
        ),
        values,
    )
}

pub async fn latest_per_source(db: &LocalDb, scope: &FactScope) -> DbResult<Vec<FactRow>> {
    let (sql, values) = latest_per_source_query(scope);
    db.query_all(sql, values, from_row).await
}

fn latest_for_source_query(scope: &FactScope, source: &str) -> (String, Vec<Value>) {
    let (index, scope, mut values) = source_access(scope);
    values.push(source.to_owned().into());
    (
        format!(
            "SELECT {COLUMNS} FROM fact_log INDEXED BY {index}
             WHERE {scope}source=? AND route_provenance IS NULL ORDER BY id DESC LIMIT 1"
        ),
        values,
    )
}

pub async fn latest_for_source(
    db: &LocalDb,
    scope: &FactScope,
    source: &str,
) -> DbResult<Option<FactRow>> {
    let (sql, values) = latest_for_source_query(scope, source);
    db.query_opt(sql, values, from_row).await
}

pub async fn latest_fact_for_subject(
    db: &LocalDb,
    source: &str,
    record_ref: &str,
) -> DbResult<Option<FactRow>> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM fact_log WHERE source=?1 AND record_ref=?2 ORDER BY id DESC LIMIT 1"),
        params![source.to_string(), record_ref.to_string()],
        from_row,
    )
    .await
}

pub async fn facts_for_subjects(
    db: &LocalDb,
    source: &str,
    record_refs: &[String],
) -> DbResult<Vec<FactRow>> {
    if record_refs.is_empty() {
        return Ok(Vec::new());
    }
    let quoted = record_refs
        .iter()
        .map(|record| format!("'{}'", record.replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(",");
    db.query_all(
        format!(
            "SELECT {COLUMNS} FROM fact_log WHERE id IN (SELECT MAX(id) FROM fact_log WHERE source=?1 AND record_ref IN ({quoted}) GROUP BY record_ref) ORDER BY id"
        ),
        params![source.to_string()],
        from_row,
    )
    .await
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PruneSelector {
    Source(String),
    Except(Vec<String>),
}

fn selector_sql(selector: &PruneSelector, column: &str) -> (String, Vec<String>) {
    match selector {
        PruneSelector::Source(source) => (format!("{column}=?3"), vec![source.clone()]),
        PruneSelector::Except(sources) if sources.is_empty() => ("1=1".to_string(), Vec::new()),
        PruneSelector::Except(sources) => {
            let quoted = sources
                .iter()
                .map(|source| format!("'{}'", source.replace('\'', "''")))
                .collect::<Vec<_>>()
                .join(",");
            (format!("{column} NOT IN ({quoted})"), Vec::new())
        }
    }
}

async fn delete_batch(
    db: &LocalDb,
    sql: String,
    sources: &[String],
    older_than_ms: i64,
    batch: i64,
) -> DbResult<u64> {
    match sources.first() {
        Some(source) => {
            db.execute(sql, params![older_than_ms, batch, source.clone()])
                .await
        }
        None => db.execute(sql, params![older_than_ms, batch]).await,
    }
}

fn prune_selection(selector: &PruneSelector) -> (String, Vec<String>) {
    let eligible = "minted_at<?1 AND route_state NOT IN ('queued','running')";
    match selector {
        PruneSelector::Source(source) => (
            format!(
                "SELECT id FROM fact_log INDEXED BY idx_fact_log_source_expiry
                 WHERE source=?3 AND {eligible} ORDER BY id LIMIT ?2"
            ),
            vec![source.clone()],
        ),
        PruneSelector::Except(_) => {
            let walk = source_walk("idx_fact_log_source_id", "");
            let (filter, _) = selector_sql(selector, "sources.key");
            (
                format!(
                    "{walk}
                     SELECT id FROM sources CROSS JOIN fact_log INDEXED BY idx_fact_log_source_expiry
                     WHERE sources.key IS NOT NULL AND {filter} AND source=sources.key AND {eligible} ORDER BY id LIMIT ?2"
                ),
                Vec::new(),
            )
        }
    }
}

pub async fn prune(
    db: &LocalDb,
    selector: &PruneSelector,
    older_than_ms: i64,
    batch: i64,
) -> DbResult<u64> {
    let (selection, sources) = prune_selection(selector);
    let sql = format!("DELETE FROM fact_log WHERE id IN ({selection})");
    delete_batch(db, sql, &sources, older_than_ms, batch).await
}

pub async fn prune_wakes(
    db: &LocalDb,
    selector: &PruneSelector,
    older_than_ms: i64,
    batch: i64,
) -> DbResult<u64> {
    let (source_sql, sources) = selector_sql(selector, "source");
    let sql = format!(
        "DELETE FROM fact_log_wakes WHERE id IN (SELECT id FROM fact_log_wakes WHERE {source_sql} AND opened_at<?1 AND delivered_at IS NOT NULL ORDER BY id LIMIT ?2)"
    );
    delete_batch(db, sql, &sources, older_than_ms, batch).await
}

pub async fn prune_receipts(db: &LocalDb, older_than_ms: i64, batch: i64) -> DbResult<u64> {
    // WHY: a request_settled receipt is the subscription's dedupe record and must
    // outlive the receipt window while its recipient job exists.
    db.execute(
        "DELETE FROM delivery_receipts WHERE id IN (
            SELECT id FROM delivery_receipts r
            WHERE state IN ('delivered','withdrawn','dropped') AND settled_at<?1
              AND (fact_key NOT GLOB 'request_settled:*'
                   OR NOT EXISTS (SELECT 1 FROM jobs WHERE id=r.recipient_id))
            ORDER BY settled_at LIMIT ?2)",
        params![older_than_ms, batch],
    )
    .await
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FactWake {
    pub id: i64,
    pub recipient_key: String,
    pub job_id: Option<String>,
    pub level: String,
    pub source: String,
    pub clause_ref: String,
    pub project_id: Option<String>,
    pub first_row_id: i64,
    pub last_row_id: i64,
    pub count: i64,
    pub opened_at: i64,
    pub deliver_after: i64,
    pub delivered_at: Option<i64>,
    pub delivered_action: Option<String>,
}

const WAKE_COLUMNS: &str = "id,recipient_key,job_id,level,source,clause_ref,project_id,first_row_id,last_row_id,count,opened_at,deliver_after,delivered_at,delivered_action";

fn wake_from_row(row: &crate::turso::Row) -> DbResult<FactWake> {
    Ok(FactWake {
        id: row.i64(0)?,
        recipient_key: row.text(1)?,
        job_id: row.opt_text(2)?,
        level: row.text(3)?,
        source: row.text(4)?,
        clause_ref: row.text(5)?,
        project_id: row.opt_text(6)?,
        first_row_id: row.i64(7)?,
        last_row_id: row.i64(8)?,
        count: row.i64(9)?,
        opened_at: row.i64(10)?,
        deliver_after: row.i64(11)?,
        delivered_at: row.opt_i64(12)?,
        delivered_action: row.opt_text(13)?,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeMatch {
    pub recipient_key: String,
    pub source: String,
    pub clause_ref: String,
    pub level: String,
    pub project_id: Option<String>,
    pub row_id: i64,
    pub at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeWindow {
    pub settle_ms: i64,
    pub max_window_ms: i64,
}

pub const PASSIVE_PROJECT_FACT_REF_PREFIX: &str = "project-passive:";

const LEVEL_RANK_SQL: &str = "CASE {} WHEN 'interrupt' THEN 2 WHEN 'wake' THEN 1 ELSE 0 END";

fn level_rank(expr: &str) -> String {
    LEVEL_RANK_SQL.replace("{}", expr)
}

pub async fn coalesce_wake(db: &LocalDb, matched: WakeMatch, window: WakeWindow) -> DbResult<i64> {
    db.write(move |conn| {
        let matched = matched.clone();
        Box::pin(async move { coalesce_wake_conn(conn, &matched, window).await })
    })
    .await
}

pub async fn coalesce_wake_conn(
    conn: &super::TrackedConnection,
    matched: &WakeMatch,
    window: WakeWindow,
) -> DbResult<i64> {
    let open = {
        let mut rows = conn
            .query(
                "SELECT id FROM fact_log_wakes WHERE recipient_key=?1 AND source=?2 AND delivered_at IS NULL AND deliver_after>?3 ORDER BY id DESC LIMIT 1",
                params![
                    matched.recipient_key.clone(),
                    matched.source.clone(),
                    matched.at_ms
                ],
            )
            .await?;
        match rows.next().await? {
            Some(row) => Some(row.i64(0)?),
            None => None,
        }
    };
    if let Some(id) = open {
        let louder = format!("{}>{}", level_rank("?7"), level_rank("level"));
        conn.execute(
            format!(
                "UPDATE fact_log_wakes SET count=count+1, first_row_id=MIN(first_row_id,?2), last_row_id=MAX(last_row_id,?2), deliver_after=MIN(MAX(deliver_after,?3+?4),opened_at+?5), project_id=CASE WHEN project_id=?6 THEN project_id ELSE NULL END, clause_ref=CASE WHEN {louder} THEN ?8 ELSE clause_ref END, level=CASE WHEN {louder} THEN ?7 ELSE level END WHERE id=?1"
            ),
            params![
                id,
                matched.row_id,
                matched.at_ms,
                window.settle_ms,
                window.max_window_ms,
                matched.project_id.clone(),
                matched.level.clone(),
                matched.clause_ref.clone()
            ],
        )
        .await?;
        return Ok(id);
    }
    let mut rows = conn
        .query(
            "INSERT INTO fact_log_wakes (recipient_key,level,source,clause_ref,project_id,first_row_id,last_row_id,count,opened_at,deliver_after) VALUES (?1,?2,?3,?4,?5,?6,?6,1,?7,?7+MIN(?8,?9)) RETURNING id",
            params![
                matched.recipient_key.clone(),
                matched.level.clone(),
                matched.source.clone(),
                matched.clause_ref.clone(),
                matched.project_id.clone(),
                matched.row_id,
                matched.at_ms,
                window.settle_ms,
                window.max_window_ms
            ],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(row.i64(0)?),
        None => Err(DbError::internal("INSERT RETURNING produced no row")),
    }
}

pub async fn raise_wake_level_conn(
    conn: &super::TrackedConnection,
    id: i64,
    level: &str,
    clause_ref: &str,
) -> DbResult<()> {
    let louder = format!("{}>{}", level_rank("?2"), level_rank("level"));
    conn.execute(
        format!(
            "UPDATE fact_log_wakes SET level=?2, clause_ref=?3 WHERE id=?1 AND delivered_at IS NULL AND {louder}"
        ),
        params![id, level.to_string(), clause_ref.to_string()],
    )
    .await?;
    Ok(())
}

pub async fn hold_wake_until_conn(
    conn: &super::TrackedConnection,
    id: i64,
    not_before_ms: i64,
) -> DbResult<()> {
    conn.execute(
        "UPDATE fact_log_wakes SET deliver_after=MAX(deliver_after, ?2) WHERE id=?1 AND delivered_at IS NULL",
        params![id, not_before_ms],
    )
    .await?;
    Ok(())
}

pub async fn claim_due_wake(
    db: &LocalDb,
    due_by_ms: i64,
    now_ms: i64,
) -> DbResult<Option<FactWake>> {
    let sql = format!(
        "UPDATE fact_log_wakes SET delivered_at=?2, delivered_action='delivering' WHERE id=(SELECT MIN(id) FROM fact_log_wakes WHERE delivered_at IS NULL AND deliver_after<=?1) AND delivered_at IS NULL RETURNING {WAKE_COLUMNS}"
    );
    db.write(move |conn| {
        let sql = sql.clone();
        Box::pin(async move {
            let mut rows = conn.query(&sql, params![due_by_ms, now_ms]).await?;
            match rows.next().await? {
                Some(row) => Ok(Some(wake_from_row(&row)?)),
                None => Ok(None),
            }
        })
    })
    .await
}

pub async fn finish_wake(
    db: &LocalDb,
    id: i64,
    action: &str,
    job_id: Option<&str>,
) -> DbResult<()> {
    db.execute(
        "UPDATE fact_log_wakes SET delivered_action=?2, job_id=COALESCE(?3, job_id) WHERE id=?1",
        params![id, action.to_string(), job_id.map(str::to_owned)],
    )
    .await?;
    Ok(())
}

pub async fn requeue_wake(db: &LocalDb, id: i64, deliver_after: i64) -> DbResult<()> {
    db.execute(
        "UPDATE fact_log_wakes SET delivered_at=NULL, delivered_action=NULL, deliver_after=?2 WHERE id=?1",
        params![id, deliver_after],
    )
    .await?;
    Ok(())
}

pub async fn get_wakes(db: &LocalDb, ids: &[i64]) -> DbResult<Vec<FactWake>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let list = ids.iter().map(i64::to_string).collect::<Vec<_>>().join(",");
    db.query_all(
        format!("SELECT {WAKE_COLUMNS} FROM fact_log_wakes WHERE id IN ({list}) ORDER BY id"),
        (),
        wake_from_row,
    )
    .await
}

pub async fn count_facts(db: &LocalDb) -> DbResult<i64> {
    db.query_opt_i64("SELECT COUNT(*) FROM fact_log", ())
        .await?
        .ok_or_else(|| DbError::internal("COUNT returned no row"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fact(source: &str, identity: &str, record_ref: &str, minted_at: i64) -> NewFact {
        NewFact {
            project_id: Some("p".into()),
            source: source.into(),
            identity: identity.into(),
            record_ref: record_ref.into(),
            record_id: None,
            fields_json: "{}".into(),
            summary: None,
            presence: "away".into(),
            actor_job_id: None,
            origin_principal_json: None,
            origin_appearance_json: None,
            route_provenance: None,
            minted_at,
        }
    }

    #[tokio::test]
    async fn a_record_finds_its_newest_fact_by_subject_alone_and_in_a_batch() {
        let db = crate::storage::migrated_test_db("fact-log-subjects.db").await;
        let first = insert_fact(
            &db,
            fact("post_created", "a", "cairn://posts/1", 1),
            LogDedupe::Unique,
        )
        .await
        .unwrap()
        .unwrap();
        let mut again = fact("post_created", "a2", "cairn://posts/1", 2);
        again.identity = "a-again".into();
        let newest = insert_fact(&db, again, LogDedupe::Unique)
            .await
            .unwrap()
            .unwrap();
        let other = insert_fact(
            &db,
            fact("post_created", "b", "cairn://posts/2", 3),
            LogDedupe::Unique,
        )
        .await
        .unwrap()
        .unwrap();
        insert_fact(
            &db,
            fact("post_commented", "c", "cairn://posts/1", 4),
            LogDedupe::Unique,
        )
        .await
        .unwrap();
        assert!(first < newest);

        let one = latest_fact_for_subject(&db, "post_created", "cairn://posts/1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            one.id, newest,
            "the newest row of that source, not another source's"
        );
        assert!(
            latest_fact_for_subject(&db, "post_created", "cairn://posts/9")
                .await
                .unwrap()
                .is_none()
        );

        let batch = facts_for_subjects(
            &db,
            "post_created",
            &[
                "cairn://posts/1".into(),
                "cairn://posts/2".into(),
                "cairn://posts/9".into(),
                "it's quoted".into(),
            ],
        )
        .await
        .unwrap();
        assert_eq!(
            batch.iter().map(|row| row.id).collect::<Vec<_>>(),
            vec![newest, other]
        );
        assert!(facts_for_subjects(&db, "post_created", &[])
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn unique_dedupe_absorbs_a_redelivery() {
        let db = crate::storage::migrated_test_db("fact-log-unique.db").await;
        let first = insert_fact(
            &db,
            fact("github_comment", "c:1", "u", 1),
            LogDedupe::Unique,
        )
        .await
        .unwrap();
        let again = insert_fact(
            &db,
            fact("github_comment", "c:1", "u", 2),
            LogDedupe::Unique,
        )
        .await
        .unwrap();
        let other = insert_fact(
            &db,
            fact("github_comment", "c:2", "u", 3),
            LogDedupe::Unique,
        )
        .await
        .unwrap();
        assert!(first.is_some());
        assert_eq!(again, None);
        assert!(other > first);
        assert_eq!(count_facts(&db).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn transition_dedupe_records_each_change_of_state() {
        let db = crate::storage::migrated_test_db("fact-log-transition.db").await;
        let mint = |identity: &str, minted_at| {
            insert_fact(
                &db,
                fact("attention", identity, "cairn://p/cairn/1", minted_at),
                LogDedupe::Transition,
            )
        };
        assert!(mint("A", 1).await.unwrap().is_some());
        assert!(mint("A", 2).await.unwrap().is_none(), "a re-poll is no row");
        assert!(mint("B", 3).await.unwrap().is_some());
        assert!(
            mint("A", 4).await.unwrap().is_some(),
            "A again is a transition"
        );
        assert_eq!(count_facts(&db).await.unwrap(), 3);
        assert!(insert_fact(
            &db,
            fact("attention", "A", "cairn://p/cairn/2", 5),
            LogDedupe::Transition
        )
        .await
        .unwrap()
        .is_some());
    }

    #[tokio::test]
    async fn lanes_claim_rows_in_order_and_exactly_once() {
        let db = crate::storage::migrated_test_db("fact-log-claims.db").await;
        for n in 0..3 {
            insert_fact(&db, fact("s", &format!("{n}"), "r", n), LogDedupe::Unique)
                .await
                .unwrap();
        }
        let first = claim_for_index(&db, 10).await.unwrap().unwrap();
        assert_eq!((first.identity.as_str(), first.indexed_at), ("0", Some(10)));
        set_index_outcome(&db, first.id, route_state::QUEUED, None, Some("[]"))
            .await
            .unwrap();
        let second = claim_for_index(&db, 11).await.unwrap().unwrap();
        set_index_outcome(&db, second.id, route_state::QUEUED, None, None)
            .await
            .unwrap();
        let third = claim_for_index(&db, 12).await.unwrap().unwrap();
        set_index_outcome(&db, third.id, route_state::UNMATCHED, None, None)
            .await
            .unwrap();
        assert_eq!(claim_for_index(&db, 13).await.unwrap(), None);

        let running = claim_next_queued(&db, 1).await.unwrap().unwrap();
        assert_eq!(running.id, second.id);
        assert_eq!(running.route_state, route_state::RUNNING);
        assert_eq!(
            get_fact(&db, first.id).await.unwrap().unwrap().route_state,
            route_state::STALE
        );
        assert_eq!(claim_next_queued(&db, 0).await.unwrap(), None);
        finish(&db, running.id, route_state::FAILED, Some("timeout"))
            .await
            .unwrap();
        let finished = get_fact(&db, running.id).await.unwrap().unwrap();
        assert_eq!(
            (
                finished.route_state.as_str(),
                finished.route_note.as_deref()
            ),
            (route_state::FAILED, Some("timeout"))
        );
    }

    #[tokio::test]
    async fn restart_interrupts_running_rows_and_stales_old_unindexed_ones() {
        let db = crate::storage::migrated_test_db("fact-log-recover.db").await;
        let running = insert_fact(&db, fact("s", "run", "r", 100), LogDedupe::Unique)
            .await
            .unwrap()
            .unwrap();
        set_index_outcome(&db, running, route_state::QUEUED, None, None)
            .await
            .unwrap();
        claim_next_queued(&db, 0).await.unwrap().unwrap();
        claim_for_index(&db, 100).await.unwrap().unwrap();
        let indexing = insert_fact(&db, fact("s", "indexing", "r", 300), LogDedupe::Unique)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            claim_for_index(&db, 300).await.unwrap().unwrap().id,
            indexing
        );
        let old = insert_fact(&db, fact("s", "old", "r", 1), LogDedupe::Unique)
            .await
            .unwrap()
            .unwrap();
        let fresh = insert_fact(&db, fact("s", "fresh", "r", 500), LogDedupe::Unique)
            .await
            .unwrap()
            .unwrap();
        let firing = crate::storage::insert_route_firing(
            &db,
            crate::storage::NewRouteFiring {
                route_id: "r".into(),
                scope_key: "workspace".into(),
                project_id: None,
                trigger_source: "s".into(),
                fact_identity: "run".into(),
                fact_summary: None,
                status: "delivering".into(),
                drop_reason: None,
                transforms_json: Some("[]".into()),
                sink_kind: "message".into(),
                sink_ref: Some("cairn://p/x/t/devops".into()),
                payload_text: None,
                error: None,
                created_at: 100,
                fact_log_id: Some(running),
            },
        )
        .await
        .unwrap();
        let recovery = recover_on_start(&db, 600, 50).await.unwrap();
        assert_eq!(
            recovery,
            Recovery {
                interrupted: 1,
                stale: 1,
                reindexed: 1,
                requeued_wakes: 0,
                interrupted_firings: 1,
            }
        );
        assert_eq!(
            crate::storage::get_route_firing(&db, "workspace", "r", firing.seq)
                .await
                .unwrap()
                .unwrap()
                .status,
            "interrupted",
            "a firing caught mid-delivery is settled, never re-fired"
        );
        let db = &db;
        let state = |id| async move { get_fact(db, id).await.unwrap().unwrap().route_state };
        assert_eq!(state(running).await, route_state::INTERRUPTED);
        assert_eq!(
            get_fact(db, indexing).await.unwrap().unwrap().indexed_at,
            None,
            "a row caught mid-index is indexed again: its receipts are idempotent"
        );
        assert_eq!(state(indexing).await, route_state::PENDING);
        assert_eq!(state(old).await, route_state::STALE);
        assert_eq!(state(fresh).await, route_state::PENDING);
    }

    #[tokio::test]
    async fn scoped_reads_and_samples() {
        let db = crate::storage::migrated_test_db("fact-log-scopes.db").await;
        let mut workspace = fact("attention", "w", "r", 1);
        workspace.project_id = None;
        insert_fact(&db, workspace, LogDedupe::Unique)
            .await
            .unwrap();
        insert_fact(&db, fact("attention", "p1", "r", 2), LogDedupe::Unique)
            .await
            .unwrap();
        insert_fact(&db, fact("file_changed", "f", "r", 3), LogDedupe::Unique)
            .await
            .unwrap();
        let mut generated = fact("file_changed", "g", "r", 4);
        generated.route_provenance = Some("route".into());
        insert_fact(&db, generated, LogDedupe::Unique)
            .await
            .unwrap();

        let mut other = fact("attention", "other", "r", 5);
        other.project_id = Some("other".into());
        insert_fact(&db, other, LogDedupe::Unique).await.unwrap();

        let filter = |scope, source: Option<&str>| FactFilter {
            scope,
            source: source.map(str::to_owned),
            since_ms: None,
            from_id: None,
            to_id: None,
            limit: 50,
            offset: 0,
        };
        let project = list_facts(&db, filter(FactScope::Project("p".into()), None))
            .await
            .unwrap();
        assert_eq!(
            project
                .iter()
                .map(|r| r.identity.as_str())
                .collect::<Vec<_>>(),
            vec!["g", "f", "p1"],
            "newest first, and the project-less row is not a project event"
        );
        let workspace_rows = list_facts(&db, filter(FactScope::Workspace, Some("attention")))
            .await
            .unwrap();
        assert_eq!(workspace_rows.len(), 3);
        let ranged = list_facts(
            &db,
            FactFilter {
                from_id: Some(project[2].id),
                to_id: Some(project[1].id),
                ..filter(FactScope::Workspace, None)
            },
        )
        .await
        .unwrap();
        assert_eq!(
            ranged
                .iter()
                .map(|r| r.identity.as_str())
                .collect::<Vec<_>>(),
            vec!["f", "p1"],
            "from/to bound the ids inclusively"
        );

        let samples = latest_per_source(&db, &FactScope::Project("p".into()))
            .await
            .unwrap();
        let mut sampled = samples
            .iter()
            .map(|r| r.identity.as_str())
            .collect::<Vec<_>>();
        sampled.sort_unstable();
        assert_eq!(
            sampled,
            vec!["f", "p1"],
            "route-generated rows are not samples"
        );
        assert_eq!(
            latest_for_source(&db, &FactScope::Workspace, "attention")
                .await
                .unwrap()
                .unwrap()
                .identity,
            "other"
        );
        let project = FactScope::Project("p".into());
        for (source, expected) in [
            ("attention", Some("p1")),
            ("file_changed", Some("f")),
            ("absent", None),
        ] {
            let sample = latest_for_source(&db, &project, source).await.unwrap();
            assert_eq!(sample.as_ref().map(|row| row.identity.as_str()), expected);
        }

        for (scope, index) in [
            (project, "idx_fact_log_project_source_id"),
            (FactScope::Workspace, "idx_fact_log_source_id"),
        ] {
            let plan = seek_plan(&db, latest_per_source_query(&scope), index).await;
            assert!(
                plan.iter().any(|line| line.contains("source>?")),
                "{plan:?}"
            );
            for source in ["attention", "file_changed", "absent"] {
                seek_plan(&db, latest_for_source_query(&scope, source), index).await;
            }
            seek_plan(
                &db,
                list_facts_query(filter(scope, Some("attention")), false),
                index,
            )
            .await;
        }
    }

    #[tokio::test]
    async fn source_pages_seek_sparse_time_windows_without_assuming_id_order() {
        let db = crate::storage::migrated_test_db("fact-log-source-time.db").await;
        for (identity, time) in [
            ("oldest-id", 90),
            ("middle-id", 80),
            ("newer-id", 84),
            ("outside-1", 1),
            ("outside-2", 2),
            ("outside-3", 3),
            ("outside-4", 4),
            ("outside-5", 5),
        ] {
            insert_fact(&db, fact("s", identity, "r", time), LogDedupe::Unique)
                .await
                .unwrap();
        }
        let mut other = fact("s", "other-project", "r", 82);
        other.project_id = Some("other".into());
        let other_id = insert_fact(&db, other, LogDedupe::Unique)
            .await
            .unwrap()
            .unwrap();

        for (scope, expected) in [
            (FactScope::Workspace, "newer-id"),
            (FactScope::Project("p".into()), "middle-id"),
        ] {
            let filter = FactFilter {
                scope,
                source: Some("s".into()),
                since_ms: Some(80),
                from_id: None,
                to_id: Some(other_id),
                limit: 1,
                offset: 1,
            };
            let plan = seek_plan(
                &db,
                list_facts_query(filter.clone(), true),
                "idx_fact_log_source_expiry",
            )
            .await;
            assert!(
                plan.iter().any(|line| line.contains("minted_at>")),
                "{plan:?}"
            );
            let page = list_facts(&db, filter.clone()).await.unwrap();
            assert_eq!(page.len(), 1);
            assert_eq!(page[0].identity, expected);
            let wide = list_facts(
                &db,
                FactFilter {
                    since_ms: Some(0),
                    ..filter
                },
            )
            .await
            .unwrap();
            let wide_expected = if expected == "newer-id" {
                "outside-5"
            } else {
                "outside-4"
            };
            assert_eq!(wide[0].identity, wide_expected);
        }
    }

    async fn seek_plan(
        db: &LocalDb,
        (sql, values): (String, Vec<Value>),
        index: &str,
    ) -> Vec<String> {
        let plan = db
            .query_all(format!("EXPLAIN QUERY PLAN {sql}"), values, |row| {
                row.text(3)
            })
            .await
            .unwrap();
        assert!(
            plan.iter()
                .any(|line| line.contains("SEARCH") && line.contains(index)),
            "{plan:?}"
        );
        assert!(
            !plan.iter().any(|line| line.contains("SCAN fact_log")),
            "{plan:?}"
        );
        plan
    }

    #[tokio::test]
    async fn prune_spares_rows_the_route_lane_owns() {
        let db = crate::storage::migrated_test_db("fact-log-prune.db").await;
        let queued = insert_fact(&db, fact("a", "q", "r", 1), LogDedupe::Unique)
            .await
            .unwrap()
            .unwrap();
        set_index_outcome(&db, queued, route_state::QUEUED, None, None)
            .await
            .unwrap();
        insert_fact(&db, fact("a", "old", "r", 2), LogDedupe::Unique)
            .await
            .unwrap();
        insert_fact(&db, fact("b", "old-b", "r", 2), LogDedupe::Unique)
            .await
            .unwrap();
        insert_fact(&db, fact("a", "new", "r", 100), LogDedupe::Unique)
            .await
            .unwrap();
        for selector in [
            PruneSelector::Source("a".into()),
            PruneSelector::Except(vec!["a".into()]),
        ] {
            let (sql, sources) = prune_selection(&selector);
            let mut values = vec![50_i64.into(), 1000_i64.into()];
            values.extend(sources.into_iter().map(Value::Text));
            let plan = seek_plan(&db, (sql, values), "idx_fact_log_source_expiry").await;
            assert!(
                plan.iter().any(|line| line.contains("minted_at<?")),
                "{plan:?}"
            );
        }
        let running = insert_fact(&db, fact("a", "running", "r", 1), LogDedupe::Unique)
            .await
            .unwrap()
            .unwrap();
        set_index_outcome(&db, running, route_state::RUNNING, None, None)
            .await
            .unwrap();
        let removed = prune(&db, &PruneSelector::Source("a".into()), 50, 1000)
            .await
            .unwrap();
        assert_eq!(removed, 1, "only the settled old row of source a");
        let removed = prune(&db, &PruneSelector::Except(vec!["a".into()]), 50, 1000)
            .await
            .unwrap();
        assert_eq!(
            removed, 1,
            "the default retention covers every other source"
        );
        assert_eq!(count_facts(&db).await.unwrap(), 3);
        for (id, state) in [
            (queued, route_state::QUEUED),
            (running, route_state::RUNNING),
        ] {
            assert_eq!(get_fact(&db, id).await.unwrap().unwrap().route_state, state);
        }
    }

    async fn seed_source_benchmark(path: &std::path::Path, count: i64, indexed: bool) -> LocalDb {
        let migration = |name: &str| {
            crate::storage::TURSO_MIGRATIONS
                .iter()
                .find(|migration| migration.name() == name)
                .unwrap()
                .sql()
        };
        {
            let db = crate::turso::Builder::new_local(&path.to_string_lossy())
                .build()
                .await
                .unwrap();
            let conn = db.connect().unwrap();
            let (schema, _) = migration("fact_log")
                .split_once("ALTER TABLE route_firings")
                .unwrap();
            conn.execute_batch(schema).await.unwrap();
            let mut start = 1;
            while start <= count {
                let end = (start + 9_999).min(count);
                if let Some(path) = std::env::var_os("CAIRN_BATCH_PROGRESS") {
                    let _ =
                        std::fs::write(path, format!("Seeding indexed={indexed}: {end}/{count}"));
                }
                conn.execute_batch(&format!(
                    "WITH RECURSIVE seq(i) AS (SELECT {start} UNION ALL SELECT i+1 FROM seq WHERE i<{end})
                     INSERT INTO fact_log(id, project_id, source, identity, record_ref, fields_json,
                                          presence, minted_at, route_provenance, route_state)
                     SELECT i, CASE WHEN i%7=0 THEN NULL ELSE 'p'||(i%7) END,
                            CASE WHEN i%100<70 THEN 'file_changed' WHEN i%100<97 THEN 'attention'
                                 ELSE 'other'||(i%100) END,
                            'identity'||i, 'record'||i, '{{}}', 'away', i,
                            CASE WHEN i>{count}-64 THEN 'generated' END,
                            CASE WHEN i%23=0 AND i<165 THEN 'running' ELSE 'done' END
                     FROM seq"
                ))
                .await
                .unwrap();
                start = end + 1;
            }
            if indexed {
                conn.execute_batch(migration("fact_log_source_seeks"))
                    .await
                    .unwrap();
            }
            let mut rows = conn
                .query("PRAGMA wal_checkpoint(TRUNCATE)", ())
                .await
                .unwrap();
            while rows.next().await.unwrap().is_some() {}
        }
        let db = LocalDb::open(path).await.unwrap();
        assert_eq!(count_facts(&db).await.unwrap(), count);
        db
    }

    #[tokio::test]
    #[ignore = "manual benchmark on skewed fact history"]
    async fn benchmark_fact_log_source_seeks() {
        use std::time::Instant;

        let dir = tempfile::tempdir().unwrap();
        for count in [1_000_i64, 220_000] {
            let before =
                seed_source_benchmark(&dir.path().join(format!("before-{count}.db")), count, false)
                    .await;
            let after =
                seed_source_benchmark(&dir.path().join(format!("after-{count}.db")), count, true)
                    .await;

            for scope in [FactScope::Workspace, FactScope::Project("p1".into())] {
                let (scoped, project) = match &scope {
                    FactScope::Workspace => (0_i64, Value::Null),
                    FactScope::Project(id) => (1_i64, Value::Text(id.clone())),
                };
                for (label, since, limit) in [
                    ("recent source page", count - 20, 50_i64),
                    ("wide source page", 0, 50),
                    ("wide source match batch", 0, 500),
                ] {
                    let filter = FactFilter {
                        scope: scope.clone(),
                        source: Some("file_changed".into()),
                        since_ms: Some(since),
                        from_id: None,
                        to_id: None,
                        limit,
                        offset: 0,
                    };
                    let old = format!(
                        "SELECT {COLUMNS} FROM fact_log WHERE (?1=0 OR project_id=?2) AND (?3 IS NULL OR source=?3) AND (?4 IS NULL OR minted_at>=?4) AND (?7 IS NULL OR id>=?7) AND (?8 IS NULL OR id<=?8) ORDER BY id DESC LIMIT ?5 OFFSET ?6"
                    );
                    let mut before_ms = Vec::new();
                    let mut after_ms = Vec::new();
                    for rep in 0..=5 {
                        let start = Instant::now();
                        let before_rows = before
                            .query_all(
                                old.clone(),
                                params![
                                    scoped,
                                    project.clone(),
                                    "file_changed",
                                    since,
                                    limit,
                                    0_i64,
                                    Value::Null,
                                    Value::Null
                                ],
                                from_row,
                            )
                            .await
                            .unwrap();
                        let old_elapsed = start.elapsed();
                        let start = Instant::now();
                        let after_rows = list_facts(&after, filter.clone()).await.unwrap();
                        let new_elapsed = start.elapsed();
                        if rep > 0 {
                            before_ms.push(old_elapsed.as_secs_f64() * 1_000.0);
                            after_ms.push(new_elapsed.as_secs_f64() * 1_000.0);
                        }
                        assert_eq!(before_rows, after_rows, "{scope:?} {label}");
                    }
                    before_ms.sort_by(f64::total_cmp);
                    after_ms.sort_by(f64::total_cmp);
                    eprintln!(
                        "{count} {scope:?} {label}: before {before_ms:.3?} ms; after {after_ms:.3?} ms"
                    );
                }
                let mut cases = vec![(
                    "latest per source",
                    (
                        format!(
                            "SELECT {COLUMNS} FROM fact_log WHERE id IN (SELECT MAX(id) FROM fact_log WHERE route_provenance IS NULL AND (?1=0 OR project_id=?2) GROUP BY source) ORDER BY minted_at DESC, source"
                        ),
                        vec![scoped.into(), project.clone()],
                    ),
                    latest_per_source_query(&scope),
                )];
                for source in ["file_changed", "github_comment"] {
                    cases.push((
                        source,
                        (
                            format!(
                                "SELECT {COLUMNS} FROM fact_log WHERE route_provenance IS NULL AND (?1=0 OR project_id=?2) AND source=?3 ORDER BY id DESC LIMIT 1"
                            ),
                            vec![scoped.into(), project.clone(), source.to_owned().into()],
                        ),
                        latest_for_source_query(&scope, source),
                    ));
                }
                cases.push((
                    "events page",
                    (
                        format!(
                            "SELECT {COLUMNS} FROM fact_log WHERE (?1=0 OR project_id=?2) AND (?3 IS NULL OR source=?3) AND (?4 IS NULL OR minted_at>=?4) AND (?7 IS NULL OR id>=?7) AND (?8 IS NULL OR id<=?8) ORDER BY id DESC LIMIT ?5 OFFSET ?6"
                        ),
                        vec![
                            scoped.into(),
                            project,
                            "other97".to_string().into(),
                            Value::Null,
                            25_i64.into(),
                            0_i64.into(),
                            Value::Null,
                            Value::Null,
                        ],
                    ),
                    list_facts_query(
                        FactFilter {
                            scope: scope.clone(),
                            source: Some("other97".into()),
                            since_ms: None,
                            from_id: None,
                            to_id: None,
                            limit: 25,
                            offset: 0,
                        },
                        false,
                    ),
                ));
                if scope == FactScope::Workspace {
                    for (label, selector) in [
                        ("source prune", PruneSelector::Source("file_changed".into())),
                        (
                            "default prune",
                            PruneSelector::Except(vec!["file_changed".into()]),
                        ),
                    ] {
                        let (old_filter, sources) = selector_sql(&selector, "source");
                        let (new_sql, _) = prune_selection(&selector);
                        let mut values = vec![165_i64.into(), 500_i64.into()];
                        values.extend(sources.into_iter().map(Value::Text));
                        cases.push((
                            label,
                            (
                                format!(
                                    "SELECT id FROM fact_log WHERE {old_filter} AND minted_at<?1 AND route_state NOT IN ('queued','running') ORDER BY id LIMIT ?2"
                                ),
                                values.clone(),
                            ),
                            (new_sql, values),
                        ));
                    }
                }
                for (label, old, new) in cases {
                    let mut before_ms = Vec::new();
                    let mut after_ms = Vec::new();
                    for rep in 0..=5 {
                        let mut ids = Vec::new();
                        for (db, (sql, values), timings) in [
                            (&before, &old, &mut before_ms),
                            (&after, &new, &mut after_ms),
                        ] {
                            let start = Instant::now();
                            ids.push(
                                db.query_all(sql.clone(), values.clone(), |row| row.i64(0))
                                    .await
                                    .unwrap(),
                            );
                            if rep > 0 {
                                timings.push(start.elapsed().as_secs_f64() * 1_000.0);
                            }
                        }
                        assert_eq!(ids[0], ids[1], "{scope:?} {label}");
                    }
                    before_ms.sort_by(f64::total_cmp);
                    after_ms.sort_by(f64::total_cmp);
                    eprintln!(
                        "{count} {scope:?} {label}: before {before_ms:.3?} ms; after {after_ms:.3?} ms"
                    );
                }
            }
        }
    }

    fn matched(job: &str, source: &str, row_id: i64, at_ms: i64) -> WakeMatch {
        WakeMatch {
            recipient_key: format!("job:{job}"),
            source: source.into(),
            clause_ref: format!("{{\"fact\":\"{source}\"}}"),
            level: "wake".into(),
            project_id: Some("p".into()),
            row_id,
            at_ms,
        }
    }

    const WINDOW: WakeWindow = WakeWindow {
        settle_ms: 30,
        max_window_ms: 100,
    };

    #[tokio::test]
    async fn rows_within_the_settle_window_fold_into_one_wake_per_job_and_source() {
        let db = crate::storage::migrated_test_db("fact-log-coalesce.db").await;
        let first = coalesce_wake(&db, matched("j", "s", 1, 0), WINDOW)
            .await
            .unwrap();
        assert_eq!(
            coalesce_wake(&db, matched("j", "s", 2, 20), WINDOW)
                .await
                .unwrap(),
            first
        );
        let other_source = coalesce_wake(&db, matched("j", "t", 3, 20), WINDOW)
            .await
            .unwrap();
        let other_job = coalesce_wake(&db, matched("k", "s", 4, 20), WINDOW)
            .await
            .unwrap();
        assert_ne!(other_source, first);
        assert_ne!(other_job, first);
        let mut elsewhere = matched("j", "s", 5, 40);
        elsewhere.project_id = Some("q".into());
        coalesce_wake(&db, elsewhere, WINDOW).await.unwrap();

        let wake = &get_wakes(&db, &[first]).await.unwrap()[0];
        assert_eq!((wake.count, wake.first_row_id, wake.last_row_id), (3, 1, 5));
        assert_eq!(
            wake.deliver_after, 70,
            "debounced to the latest row + settle"
        );
        assert_eq!(
            wake.project_id, None,
            "rows spanning projects cite the workspace view"
        );

        assert_eq!(
            claim_due_wake(&db, 49, 1).await.unwrap(),
            None,
            "nothing is due before the earliest settle"
        );
        let due = claim_due_wake(&db, 70, 1).await.unwrap().unwrap();
        assert_eq!(due.id, first);
        assert_eq!(due.delivered_action.as_deref(), Some("delivering"));
        let next = coalesce_wake(&db, matched("j", "s", 6, 75), WINDOW)
            .await
            .unwrap();
        assert_ne!(next, first);
    }

    #[tokio::test]
    async fn a_wake_keeps_the_loudest_level_any_folded_match_reached() {
        let db = crate::storage::migrated_test_db("fact-log-coalesce-level.db").await;
        let passive = |job: &str, row: i64, at: i64| {
            let mut m = matched(job, "s", row, at);
            m.clause_ref = format!("{PASSIVE_PROJECT_FACT_REF_PREFIX}s.project");
            m.level = "passive".into();
            m
        };
        let read = |id: i64| {
            let db = &db;
            async move {
                let wake = get_wakes(db, &[id]).await.unwrap().remove(0);
                (wake.level, wake.clause_ref)
            }
        };
        let trigger = ("wake".to_string(), "{\"fact\":\"s\"}".to_string());

        let id = coalesce_wake(&db, passive("j", 1, 0), WINDOW)
            .await
            .unwrap();
        let raised = coalesce_wake(&db, matched("j", "s", 2, 10), WINDOW)
            .await
            .unwrap();
        assert_eq!(raised, id);
        assert_eq!(read(id).await, trigger, "a trigger after a watch wakes");

        let other = coalesce_wake(&db, matched("k", "s", 3, 0), WINDOW)
            .await
            .unwrap();
        let kept = coalesce_wake(&db, passive("k", 4, 10), WINDOW)
            .await
            .unwrap();
        assert_eq!(kept, other);
        assert_eq!(
            read(other).await,
            trigger,
            "a watch after a trigger does not quiet it"
        );
    }

    #[tokio::test]
    async fn a_wake_is_due_no_later_than_its_max_window() {
        let db = crate::storage::migrated_test_db("fact-log-coalesce-cap.db").await;
        let mut ids = Vec::new();
        for (row, at) in (0..8).map(|n| (n + 1, n * 20)) {
            ids.push(
                coalesce_wake(&db, matched("j", "s", row, at), WINDOW)
                    .await
                    .unwrap(),
            );
        }
        let wakes = get_wakes(&db, &ids).await.unwrap();
        let wakes = wakes
            .iter()
            .map(|wake| (wake.count, wake.opened_at, wake.deliver_after))
            .collect::<Vec<_>>();
        assert_eq!(
            wakes,
            vec![(5, 0, 100), (3, 100, 170)],
            "rows at 0..80 fill the first window, capped at 100; 100 opens the next"
        );
    }

    #[tokio::test]
    async fn restart_hands_a_wake_caught_mid_delivery_back_to_the_drain() {
        let db = crate::storage::migrated_test_db("fact-log-wake-recover.db").await;
        let claimed = coalesce_wake(&db, matched("j", "s", 1, 0), WINDOW)
            .await
            .unwrap();
        claim_due_wake(&db, 1000, 1000).await.unwrap().unwrap();
        let pending = coalesce_wake(&db, matched("j", "s", 2, 900), WINDOW)
            .await
            .unwrap();
        let recovery = recover_on_start(&db, 1000, 0).await.unwrap();
        assert_eq!(recovery.requeued_wakes, 1);
        let wakes = get_wakes(&db, &[claimed, pending]).await.unwrap();
        assert_eq!(
            (wakes[0].delivered_at, wakes[0].delivered_action.as_deref()),
            (None, None),
            "the interrupted delivery is owed again"
        );
        assert_eq!(
            (wakes[1].delivered_at, wakes[1].count),
            (None, 1),
            "a pending wake survives a restart untouched"
        );
        let mut owed = Vec::new();
        while let Some(wake) = claim_due_wake(&db, 5000, 5000).await.unwrap() {
            owed.push(wake.id);
        }
        assert_eq!(owed, vec![claimed, pending]);
    }
}
