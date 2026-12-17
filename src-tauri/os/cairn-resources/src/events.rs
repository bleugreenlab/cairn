//! Read-only rendering of the durable fact log: `cairn://p/{project}/events`,
//! its workspace view `cairn://routes/events`, and one row of either.
//!
//! A row is an index entry, so it renders as a pointer: what was minted, the
//! record it points at (followed, never inlined), the threads it woke, and what
//! its routes did. Wakes render beside the route outcome so a row that matched
//! no route but woke a thread never reads as "nothing happened". A row that
//! woke a thread as part of a coalesced batch renders that batch's outcome.

use std::collections::HashMap;

use cairn_common::query::QueryParam;
use cairn_uri::{
    build_project_event_uri, build_project_route_history_entry_uri, build_route_history_entry_uri,
    build_workspace_event_uri,
};
use serde_json::Value;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::paging::{ReadLimits, RecordPage};
use cairn_core::internal::storage::{FactFilter, FactRow, FactScope, FactWake, RouteFiringRecord};
use cairn_core::routes::FactRegistry;

const DEFAULT_LIMIT: usize = 50;
const MAX_LIMIT: usize = 200;
/// How many rows a model's `match=` listing examines, newest first, before it
/// stops. A read from code examines every row.
const MATCH_SCAN_ROWS: i64 = 10_000;
const MATCH_SCAN_PAGE: i64 = 500;

#[derive(Debug, PartialEq, Eq)]
struct ListQuery {
    source: Option<String>,
    since_ms: Option<i64>,
    from_id: Option<i64>,
    to_id: Option<i64>,
    /// `None`: every matching row past `offset`.
    limit: Option<usize>,
    offset: i64,
    /// `match=`, as the trigger clause a thread would declare.
    matcher: Option<cairn_core::routes::TriggerClause>,
    /// How many rows a `match=` listing examines; `None` examines them all.
    scan_rows: Option<i64>,
}

/// `match=field:value[,field:value...]` over `source`, as a trigger clause.
/// A value keeps everything after its first `:`, so `deliveryId:bug-report:7`
/// tests `deliveryId`. The clause is validated by the registry the way a
/// standing trigger is, and may name only stored fields: listing never
/// restores content from records.
fn parse_match(source: &str, value: &str) -> Result<cairn_core::routes::TriggerClause, String> {
    let registry = FactRegistry::default();
    if registry.source(source).is_none() {
        return Err(format!(
            "Query parameter 'match': '{source}' is not a registered fact source, so no trigger clause can test its rows; list them without `match=`. Registered sources: {}",
            registry.source_names().join(", ")
        ));
    }
    let mut clause = cairn_core::routes::TriggerClause::new();
    clause.insert("fact".into(), Value::String(source.into()));
    for test in value.split(',') {
        let (field, expected) = test.split_once(':').ok_or_else(|| {
            format!(
                "Query parameter 'match' needs field:value pairs separated by commas, got '{test}'"
            )
        })?;
        let field = field.trim();
        if field.is_empty() || field == "fact" {
            return Err(format!(
                "Query parameter 'match' cannot test '{field}'; name the source with `source=`"
            ));
        }
        let base = field.strip_suffix("Prefix").unwrap_or(field);
        if registry
            .source(source)
            .is_some_and(|spec| spec.is_hydrated(base))
        {
            return Err(format!(
                "Query parameter 'match' tests stored fields only; '{base}' on {source} is restored from the record, so a listing cannot filter by it"
            ));
        }
        if clause
            .insert(field.to_string(), Value::String(expected.to_string()))
            .is_some()
        {
            return Err(format!("Query parameter 'match' names '{field}' twice"));
        }
    }
    registry
        .validate_clause(source, &clause)
        .map_err(|error| format!("Query parameter 'match': {error}"))?;
    Ok(clause)
}

/// Whether a row passes `clause`, by the matcher standing triggers use.
fn row_matches(clause: &cairn_core::routes::TriggerClause, row: &FactRow) -> bool {
    let fields = serde_json::from_str(&row.fields_json).unwrap_or_default();
    cairn_core::routes::matches(
        std::slice::from_ref(clause),
        &cairn_core::routes::Fact {
            source: &row.source,
            fields: &fields,
            presence: cairn_core::routes::log::presence_from_str(&row.presence),
        },
    )
}

fn row_id_param(key: &str, value: &str) -> Result<i64, String> {
    value
        .parse::<i64>()
        .ok()
        .filter(|id| *id >= 0)
        .ok_or_else(|| format!("Query parameter '{key}' must be a non-negative row id"))
}

fn parse_list_query(params: &[QueryParam], limits: ReadLimits) -> Result<ListQuery, String> {
    let mut query = ListQuery {
        source: None,
        since_ms: None,
        from_id: None,
        to_id: None,
        limit: None,
        offset: 0,
        matcher: None,
        scan_rows: match limits {
            ReadLimits::Paged => Some(MATCH_SCAN_ROWS),
            ReadLimits::Whole => None,
        },
    };
    let mut requested_limit = None;
    let mut match_value: Option<&str> = None;
    let mut seen: Vec<&str> = Vec::new();
    for param in params {
        let key = param.key.as_str();
        if seen.contains(&key) {
            return Err(format!("Query parameter '{key}' must be specified once"));
        }
        seen.push(key);
        match key {
            // An unregistered source is accepted: rows minted under a source
            // since retired are history and still list. The listing says the
            // source is unregistered, and `match=` refuses it.
            "source" => {
                if param.value.trim().is_empty() {
                    return Err("Query parameter 'source' must name a fact source".to_string());
                }
                query.source = Some(param.value.clone());
            }
            "since" => {
                let seconds = param.value.parse::<i64>().map_err(|_| {
                    "Query parameter 'since' must be an epoch timestamp in seconds".to_string()
                })?;
                query.since_ms = Some(seconds.saturating_mul(1000));
            }
            "match" => match_value = Some(param.value.as_str()),
            "from" => query.from_id = Some(row_id_param(key, &param.value)?),
            "to" => query.to_id = Some(row_id_param(key, &param.value)?),
            "limit" => {
                let limit = param.value.parse::<usize>().map_err(|_| {
                    "Query parameter 'limit' must be a positive integer".to_string()
                })?;
                if limit == 0 || (limits == ReadLimits::Paged && limit > MAX_LIMIT) {
                    return Err(format!(
                        "Query parameter 'limit' must be between 1 and {MAX_LIMIT}"
                    ));
                }
                requested_limit = Some(limit);
            }
            "offset" => {
                query.offset = param
                    .value
                    .parse::<i64>()
                    .ok()
                    .filter(|offset| *offset >= 0)
                    .ok_or_else(|| {
                        "Query parameter 'offset' must be a non-negative integer".to_string()
                    })?;
            }
            other => {
                return Err(format!(
                    "Unsupported query parameter '{other}' for events (accepted: source, match, since, from, to, limit, offset)"
                ))
            }
        }
    }
    query.limit = limits.limit(requested_limit, DEFAULT_LIMIT, None);
    if let Some(value) = match_value {
        let source = query.source.as_deref().ok_or(
            "Query parameter 'match' needs `source=`: it tests that source's fields, the way a standing trigger does",
        )?;
        query.matcher = Some(parse_match(source, value)?);
    }
    if let (Some(from), Some(to)) = (query.from_id, query.to_id) {
        if from > to {
            return Err(format!(
                "Query parameter 'from' ({from}) must not exceed 'to' ({to})"
            ));
        }
    }
    Ok(query)
}

async fn project_id_for_key(orch: &Orchestrator, project: &str) -> Result<String, String> {
    orch.db
        .local
        .query_text(
            "SELECT id FROM projects WHERE UPPER(key) = UPPER(?1) LIMIT 1",
            (project.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Project not found: {project}"))
}

/// Project keys by id, read once per render.
async fn project_keys(orch: &Orchestrator) -> HashMap<String, String> {
    orch.db
        .local
        .query_all("SELECT id, key FROM projects", (), |row| {
            Ok((
                cairn_core::internal::storage::RowExt::text(row, 0)?,
                cairn_core::internal::storage::RowExt::text(row, 1)?,
            ))
        })
        .await
        .map(|rows| rows.into_iter().collect())
        .unwrap_or_default()
}

fn row_uri(keys: &HashMap<String, String>, row: &FactRow) -> String {
    match row.project_id.as_ref().and_then(|id| keys.get(id)) {
        Some(key) => build_project_event_uri(key, row.id),
        None => build_workspace_event_uri(row.id),
    }
}

fn firing_uri(keys: &HashMap<String, String>, firing: &RouteFiringRecord) -> String {
    match firing
        .scope_key
        .strip_prefix("project:")
        .and_then(|id| keys.get(id))
    {
        Some(key) => build_project_route_history_entry_uri(key, &firing.route_id, firing.seq),
        None => build_route_history_entry_uri(&firing.route_id, firing.seq),
    }
}

fn minted(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|at| at.format("%Y-%m-%d %H:%M:%SZ").to_string())
        .unwrap_or_else(|| ms.to_string())
}

fn fields_of(row: &FactRow) -> serde_json::Map<String, Value> {
    serde_json::from_str(&row.fields_json).unwrap_or_default()
}

/// What the row says, in one line: the producer's summary, and for a file
/// change the node that wrote it.
fn headline(row: &FactRow) -> String {
    let mut line = row.summary.clone().unwrap_or_else(|| row.identity.clone());
    if let Some(node) = fields_of(row).get("node").and_then(Value::as_str) {
        line.push_str(&format!(" by {node}"));
    }
    line
}

fn wakes_of(row: &FactRow) -> Vec<Value> {
    row.wakes_json
        .as_deref()
        .and_then(|json| serde_json::from_str(json).ok())
        .unwrap_or_default()
}

/// The coalesced wakes these rows' wake records point at, read once per render.
async fn coalesced_wakes(orch: &Orchestrator, rows: &[FactRow]) -> HashMap<i64, FactWake> {
    let mut ids: Vec<i64> = rows
        .iter()
        .flat_map(wakes_of)
        .filter_map(|wake| wake["wake"].as_i64())
        .collect();
    ids.sort_unstable();
    ids.dedup();
    cairn_core::internal::storage::get_fact_wakes(&orch.db.local, &ids)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|wake| (wake.id, wake))
        .collect()
}

fn plural(count: i64, noun: &str) -> String {
    format!("{count} {noun}{}", if count == 1 { "" } else { "s" })
}

/// Where one wake record stands: delivered, still pending in a coalesced
/// batch, or some other outcome.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WakeStanding {
    Delivered,
    Pending,
    Other,
}

/// One wake record's standing and how it reads. A coalesced record takes its
/// batch's outcome, so a row that woke a thread as one of twenty reads as
/// having woken it.
fn wake_target(wake: &Value, batches: &HashMap<i64, FactWake>) -> (WakeStanding, String) {
    let target = wake["uri"]
        .as_str()
        .or_else(|| wake["job"].as_str())
        .unwrap_or("?");
    match wake["action"].as_str() {
        Some("delivered") | None => (WakeStanding::Delivered, target.to_string()),
        Some("coalesced") => {
            let Some(batch) = wake["wake"].as_i64().and_then(|id| batches.get(&id)) else {
                return (
                    WakeStanding::Other,
                    format!("{target} (coalesced; its wake record was pruned)"),
                );
            };
            match batch.delivered_action.as_deref() {
                None => (
                    WakeStanding::Pending,
                    format!(
                        "{target} (coalesced, pending: {} so far)",
                        plural(batch.count, "row")
                    ),
                ),
                Some("delivered") if batch.count == 1 => {
                    (WakeStanding::Delivered, target.to_string())
                }
                Some("delivered") => (
                    WakeStanding::Delivered,
                    format!("{target} (coalesced, {})", plural(batch.count, "row")),
                ),
                Some(action) => (
                    WakeStanding::Other,
                    format!(
                        "{target} (coalesced, {}, {action})",
                        plural(batch.count, "row")
                    ),
                ),
            }
        }
        Some(action) => (WakeStanding::Other, format!("{target} ({action})")),
    }
}

fn wakes_segment(row: &FactRow, batches: &HashMap<i64, FactWake>) -> String {
    let wakes = wakes_of(row);
    if wakes.is_empty() {
        return "woke no threads".to_string();
    }
    let targets: Vec<_> = wakes
        .iter()
        .map(|wake| wake_target(wake, batches))
        .collect();
    let count = |standing| targets.iter().filter(|(s, _)| *s == standing).count() as i64;
    let pending = count(WakeStanding::Pending);
    format!(
        "woke {}{}: {}",
        plural(count(WakeStanding::Delivered), "thread"),
        if pending > 0 {
            format!(", {pending} pending")
        } else {
            String::new()
        },
        targets
            .into_iter()
            .map(|(_, text)| text)
            .collect::<Vec<_>>()
            .join(", ")
    )
}

fn routes_segment(
    keys: &HashMap<String, String>,
    row: &FactRow,
    firings: &[RouteFiringRecord],
) -> String {
    let state = match row.route_state.as_str() {
        "route_generated" => "not routed (route-generated)".to_string(),
        state => state.to_string(),
    };
    let mut segment = format!("routes: {state}");
    if let Some(note) = &row.route_note {
        segment.push_str(&format!(" ({note})"));
    }
    for firing in firings {
        let outcome = match (&firing.drop_reason, &firing.error) {
            (Some(reason), _) => format!("{} {reason}", firing.status),
            (None, Some(error)) => format!("{}: {error}", firing.status),
            _ => firing.status.clone(),
        };
        segment.push_str(&format!(
            "\n    [{} #{}]({}) {} → {}{}",
            firing.route_id,
            firing.seq,
            firing_uri(keys, firing),
            outcome,
            firing.sink_kind,
            firing
                .sink_ref
                .as_deref()
                .map(|sink| format!(" {sink}"))
                .unwrap_or_default()
        ));
    }
    segment
}

async fn firings_for(orch: &Orchestrator, row: &FactRow) -> Vec<RouteFiringRecord> {
    cairn_core::internal::storage::list_firings_for_fact(&orch.db.local, row.id)
        .await
        .unwrap_or_default()
}

/// `cairn://p/{project}/events` (`project` set) or `cairn://routes/events`.
pub async fn list(
    orch: &Orchestrator,
    project: Option<&str>,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    let page = list_page(orch, project, params, limits).await?;
    let mut out = page.body;
    if page.more {
        out.push_str(&format!(
            "\nMore rows may follow: add `offset={}`.\n",
            page.offset + page.shown
        ));
    }
    Ok(out)
}

/// One page of [`list`], counted in rows. The total is not counted: a `match=`
/// listing would have to scan every row to know it.
pub(crate) async fn list_page(
    orch: &Orchestrator,
    project: Option<&str>,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<RecordPage, String> {
    let query = parse_list_query(params, limits)?;
    let scope = match project {
        Some(project) => FactScope::Project(project_id_for_key(orch, project).await?),
        None => FactScope::Workspace,
    };
    let filter = |limit, offset| FactFilter {
        scope: scope.clone(),
        source: query.source.clone(),
        since_ms: query.since_ms,
        from_id: query.from_id,
        to_id: query.to_id,
        limit,
        offset,
    };
    let mut scan_note = None;
    let rows = match &query.matcher {
        None => cairn_core::internal::storage::list_facts(
            &orch.db.local,
            filter(
                cairn_core::internal::storage::sql_limit(query.limit),
                query.offset,
            ),
        )
        .await
        .map_err(|error| error.to_string())?,
        // The clause is evaluated in Rust by the trigger matcher, so the scan
        // pages through the source's rows; `offset` and `limit` count matches.
        Some(clause) => {
            let mut matched = Vec::new();
            let mut skipped = 0;
            let mut scanned = 0;
            'scan: while query.scan_rows.is_none_or(|rows| scanned < rows) {
                let page = cairn_core::internal::storage::list_facts(
                    &orch.db.local,
                    filter(MATCH_SCAN_PAGE, scanned),
                )
                .await
                .map_err(|error| error.to_string())?;
                let exhausted = (page.len() as i64) < MATCH_SCAN_PAGE;
                scanned += page.len() as i64;
                for row in page {
                    if !row_matches(clause, &row) {
                        continue;
                    }
                    if skipped < query.offset {
                        skipped += 1;
                    } else {
                        matched.push(row);
                        if query.limit == Some(matched.len()) {
                            break 'scan;
                        }
                    }
                }
                if exhausted {
                    break;
                }
            }
            if query.scan_rows.is_some_and(|rows| scanned >= rows)
                && query.limit.is_none_or(|limit| matched.len() < limit)
            {
                scan_note = Some(format!(
                    "\nOnly the newest {MATCH_SCAN_ROWS} rows were examined; narrow with `since`, `from`, or `to` to look further back.\n"
                ));
            }
            matched
        }
    };
    let keys = project_keys(orch).await;
    let batches = coalesced_wakes(orch, &rows).await;
    let title = match project {
        Some(project) => format!("# Events — {project}"),
        None => "# Events — workspace".to_string(),
    };
    let mut out = format!(
        "{title}\n\nNewest first. Each row points at its record; read the record for content.\n"
    );
    if let Some(source) = &query.source {
        let registry = FactRegistry::default();
        if registry.source(source).is_none() {
            out.push_str(&format!(
                "\n'{source}' is not a registered fact source: any rows listed are history, kept with their stored fields and record pointers. Registered sources: {}\n",
                registry.source_names().join(", ")
            ));
        }
    }
    if rows.is_empty() {
        out.push_str("\nNo events match.\n");
    }
    let mut unit_ends = Vec::with_capacity(rows.len());
    for row in &rows {
        let firings = firings_for(orch, row).await;
        out.push_str(&format!(
            "\n[#{}]({}) {} {}  {}\n  {} · {}\n  record: {}\n",
            row.id,
            row_uri(&keys, row),
            minted(row.minted_at),
            row.source,
            headline(row),
            wakes_segment(row, &batches),
            routes_segment(&keys, row, &firings),
            row.record_ref,
        ));
        unit_ends.push(cairn_core::internal::resource_support::paging::record_end(
            &out,
        ));
    }
    if let Some(note) = scan_note {
        out.push_str(&note);
    }
    Ok(RecordPage {
        body: out,
        noun: "events",
        offset: query.offset as usize,
        limit: query.limit,
        shown: rows.len(),
        total: None,
        // A full page is the only signal a further one may exist.
        more: !rows.is_empty() && query.limit == Some(rows.len()),
        prelude_lines: None,
        unit_ends: Some(unit_ends),
        continue_at: None,
    })
}

/// What a source's `record_id` is a key of. A row of a source no longer in
/// the registry is history: its key is shown under a generic label.
fn record_id_label(source: &str) -> &'static str {
    match source {
        "attention" => "issues.id",
        "github_comment" => "GitHub comment id",
        "file_changed" => "file_changes.id",
        "post_created" => "posts.id",
        "post_commented" => "post_comments.id",
        "ingress" => "ingress_events.id",
        "channel_message" => "channel_inbound.id",
        cairn_core::internal::fleet::unreturned::EXECUTOR_UPDATE_UNRETURNED => "executor id",
        _ if FactRegistry::default().source(source).is_some() => "record id",
        _ => "record id (unregistered source)",
    }
}

/// `cairn://p/{project}/events/{id}` (`project` set) or `cairn://routes/events/{id}`.
pub async fn member(
    orch: &Orchestrator,
    project: Option<&str>,
    id: i64,
    params: &[QueryParam],
) -> Result<String, String> {
    let mut explain: Option<String> = None;
    for param in params {
        match param.key.as_str() {
            "explain" if explain.is_some() => {
                return Err("Query parameter 'explain' must be specified once".to_string())
            }
            "explain" => match cairn_uri::parse_uri(param.value.trim()) {
                Some(resource) => explain = Some(resource.to_uri()),
                None => {
                    return Err(format!(
                        "Query parameter 'explain' must be a thread or node URI, got '{}'",
                        param.value
                    ))
                }
            },
            other => {
                return Err(format!(
                    "Unsupported query parameter '{other}' for an event (accepted: explain)"
                ))
            }
        }
    }
    let not_found = || match project {
        Some(project) => format!("Event not found: {}", build_project_event_uri(project, id)),
        None => format!("Event not found: {}", build_workspace_event_uri(id)),
    };
    let row = match cairn_core::internal::storage::get_fact(&orch.db.local, id).await {
        Ok(Some(row)) => row,
        Ok(None) => return Err(not_found()),
        Err(error) => return Err(error.to_string()),
    };
    if let Some(project) = project {
        match project_id_for_key(orch, project).await {
            Ok(project_id) if row.project_id.as_deref() == Some(project_id.as_str()) => {}
            Ok(_) => return Err(not_found()),
            Err(error) => return Err(error),
        }
    }
    let keys = project_keys(orch).await;
    let firings = firings_for(orch, &row).await;
    let fields = serde_json::to_string_pretty(&fields_of(&row)).unwrap_or_default();
    let wakes = wakes_of(&row);
    let batches = coalesced_wakes(orch, std::slice::from_ref(&row)).await;
    let mut out = format!(
        "# Event #{} — {}\n\n{}\n\n",
        row.id,
        row.source,
        headline(&row)
    );
    out.push_str(&format!("- canonical: {}\n", row_uri(&keys, &row)));
    out.push_str(&format!("- minted: {}\n", minted(row.minted_at)));
    out.push_str(&format!(
        "- project: {}\n",
        row.project_id
            .as_ref()
            .map(|id| keys.get(id).cloned().unwrap_or_else(|| id.clone()))
            .unwrap_or_else(|| "none (workspace fact)".to_string())
    ));
    out.push_str(&format!("- identity: {}\n", row.identity));
    out.push_str(&format!("- presence: {}\n", row.presence));
    if let Some(actor) = &row.actor_job_id {
        out.push_str(&format!("- actor job: {actor}\n"));
    }
    if let Some(provenance) = &row.route_provenance {
        out.push_str(&format!("- produced by route: {provenance}\n"));
    }
    out.push_str(&format!(
        "- origin: {}\n",
        if row.origin_principal_json.is_some() {
            "recorded"
        } else {
            "none"
        }
    ));
    out.push_str(&format!(
        "\n## Record\n\n- ref: {}\n- {}: {}\n\nContent is not stored here; follow the ref.\n",
        row.record_ref,
        record_id_label(&row.source),
        row.record_id.as_deref().unwrap_or("none")
    ));
    out.push_str(&format!("\n## Fields\n\n```json\n{fields}\n```\n"));
    out.push_str("\n## Wakes\n\n");
    if wakes.is_empty() {
        out.push_str("No thread was woken.\n");
    } else {
        for wake in &wakes {
            let action = wake["action"].as_str().unwrap_or("?");
            let outcome = match wake["wake"].as_i64().and_then(|id| batches.get(&id)) {
                Some(batch) => format!(
                    "coalesced into wake #{} ({}, ids {}\u{2013}{}): {}",
                    batch.id,
                    plural(batch.count, "row"),
                    batch.first_row_id,
                    batch.last_row_id,
                    batch.delivered_action.clone().unwrap_or_else(|| format!(
                        "pending until {}",
                        minted(batch.deliver_after)
                    ))
                ),
                None => action.to_string(),
            };
            let via = wake["via"]
                .as_str()
                .map(|field| format!("addressed via {field} · "))
                .unwrap_or_default();
            out.push_str(&format!(
                "- {} · job {} · {via}{outcome}\n",
                wake["uri"].as_str().unwrap_or("?"),
                wake["job"].as_str().unwrap_or("?"),
            ));
        }
    }
    if let Some(home) = explain {
        out.push_str(&explain_segment(orch, &row, &home).await);
    }
    out.push_str(&format!(
        "\n## Routes\n\n{}\n",
        routes_segment(&keys, &row, &firings)
    ));
    let filter = cairn_core::internal::storage::route_feedback::RouteFeedbackFilter {
        project_key: row.project_id.as_ref().and_then(|id| keys.get(id)).cloned(),
        event_id: Some(row.id),
        ..Default::default()
    };
    match cairn_core::internal::storage::route_feedback::list(&orch.db.local, &filter, 0, None)
        .await
    {
        Ok(rows) if !rows.is_empty() => {
            out.push_str("\n### Feedback\n");
            for feedback in &rows {
                out.push_str(&format!("\n{}\n", render_feedback_row(feedback)));
            }
        }
        Err(error) => out.push_str(&format!("\nReading event feedback failed: {error}\n")),
        _ => {}
    }
    Ok(out)
}

/// Why this row did or did not wake the thread at `home`, clause by clause.
async fn explain_segment(orch: &Orchestrator, row: &FactRow, home: &str) -> String {
    let mut out = format!(
        "\n## Standing triggers of {home}\n\nEvaluated now, against the thread's current triggers. What was actually delivered is under Wakes, and can differ if the triggers changed since or the wake was muted.\n\n"
    );
    let addressed = match cairn_core::routes::addressed_via(orch, row, home).await {
        Ok(addressed) => addressed,
        Err(error) => {
            out.push_str(&format!(
                "Could not resolve the row's addressees: {error}\n"
            ));
            None
        }
    };
    if let Some(field) = addressed {
        out.push_str(&format!(
            "- addressed via {field}: the row names {home}, which wakes it whatever its standing triggers say (unless it is the row's own write or outside its project)\n"
        ));
    }
    match cairn_core::routes::explain_thread_triggers(orch, row, home).await {
        Err(error) => out.push_str(&format!("Could not evaluate: {error}\n")),
        Ok(verdicts) if verdicts.is_empty() && addressed.is_some() => {}
        Ok(verdicts) if verdicts.is_empty() => out.push_str(&format!(
            "{home} has no standing trigger on {}.\n",
            row.source
        )),
        Ok(verdicts) => {
            for verdict in verdicts {
                if verdict.reasons.is_empty() {
                    out.push_str(&format!("- would wake: `{}`\n", verdict.clause_ref));
                    continue;
                }
                out.push_str(&format!("- would not wake: `{}`\n", verdict.clause_ref));
                for reason in verdict.reasons {
                    out.push_str(&format!("  - {reason}\n"));
                }
            }
        }
    }
    out
}

const FEEDBACK_URI: &str = "cairn://p/{project}/events/feedback";
const FEEDBACK_DEFAULT_LIMIT: usize = 50;
const FEEDBACK_MAX_LIMIT: usize = 500;
const FEEDBACK_OUTCOMES: [&str; 6] = [
    "admitted",
    "below_threshold",
    "refused",
    "unanswerable",
    "failed",
    cairn_core::internal::storage::route_feedback::OUTCOME_UNRECORDED,
];

/// The read's filter and page, or the sentence refusing a query value.
pub(crate) fn feedback_query(
    project: &str,
    params: &[QueryParam],
    limits: cairn_core::internal::resource_support::paging::ReadLimits,
) -> Result<FeedbackQuery, String> {
    use cairn_core::internal::storage::route_feedback::{Engagement, RouteFeedbackFilter};
    let mut filter = RouteFeedbackFilter {
        project_key: Some(project.to_string()),
        ..Default::default()
    };
    let mut offset = 0;
    let mut requested = None;
    let mut limit_note = None;
    for param in params {
        let value = param.value.trim();
        match param.key.as_str() {
            "route" => filter.route = Some(value.to_string()),
            "source" => filter.source = Some(value.to_string()),
            "since" => {
                filter.since = Some(value.parse().map_err(|_| {
                    format!("since must be epoch seconds for {FEEDBACK_URI}; got '{value}'")
                })?)
            }
            "limit" => {
                let asked = value.parse::<i64>().map_err(|_| {
                    format!("limit must be a number for {FEEDBACK_URI}; got '{value}'")
                })?;
                (requested, limit_note) = if asked < 1 {
                    let shown = match limits {
                        cairn_core::internal::resource_support::paging::ReadLimits::Paged => {
                            format!("this page shows the default {FEEDBACK_DEFAULT_LIMIT}")
                        }
                        cairn_core::internal::resource_support::paging::ReadLimits::Whole => "this read shows every row".to_string(),
                    };
                    (
                        None,
                        Some(format!("`limit={asked}` holds no rows, so {shown}.")),
                    )
                } else {
                    let asked = usize::try_from(asked).unwrap_or(usize::MAX);
                    let held = limits == cairn_core::internal::resource_support::paging::ReadLimits::Paged
                        && asked > FEEDBACK_MAX_LIMIT;
                    (
                        Some(asked),
                        held.then(|| format!(
                            "`limit={asked}` was held to {FEEDBACK_MAX_LIMIT} rows, the most one page holds; the footer names the next page."
                        )),
                    )
                };
            }
            "offset" => {
                offset = value
                    .parse::<i64>()
                    .ok()
                    .filter(|offset| *offset >= 0)
                    .ok_or_else(|| {
                        format!("offset must be a non-negative number for {FEEDBACK_URI}; got '{value}'")
                    })?;
            }
            "verdict" if matches!(value, "not_mine" | "reroute") => {
                filter.verdict = Some(value.to_string())
            }
            "verdict" => {
                return Err(format!(
                    "Unknown verdict '{value}' for {FEEDBACK_URI}; expected not_mine or reroute"
                ))
            }
            "outcome" if FEEDBACK_OUTCOMES.contains(&value) => {
                filter.outcome = Some(value.to_string())
            }
            "outcome" => {
                return Err(format!(
                    "Unknown outcome '{value}' for {FEEDBACK_URI}; expected one of {}",
                    FEEDBACK_OUTCOMES.join(", ")
                ))
            }
            "thread" => match cairn_uri::parse_uri(value)
                .as_ref()
                .and_then(cairn_uri::thread_root)
            {
                Some(_) => filter.thread = Some(cairn_uri::canonicalize_uri_identity(value)),
                None => {
                    return Err(format!(
                        "thread must be a thread URI such as cairn://p/PROJECT/THREAD for {FEEDBACK_URI}; got '{value}'"
                    ))
                }
            },
            "engaged" => {
                filter.engaged = Some(match value {
                    "true" => Engagement::Engaged,
                    "false" => Engagement::NotEngaged,
                    "unchecked" => Engagement::Unchecked,
                    _ => {
                        return Err(format!(
                            "Unknown engaged '{value}' for {FEEDBACK_URI}; expected true, false, or unchecked"
                        ))
                    }
                })
            }
            other => {
                return Err(format!(
                    "Unsupported query parameter '{other}' for {FEEDBACK_URI}"
                ))
            }
        }
    }
    Ok(FeedbackQuery {
        filter,
        offset,
        limit: limits.limit(requested, FEEDBACK_DEFAULT_LIMIT, Some(FEEDBACK_MAX_LIMIT)),
        limit_note,
    })
}

/// A label-set read: its filter, its page (`limit` `None` is every row), and
/// why the page's `limit` differs from the one asked for, when it does.
pub(crate) struct FeedbackQuery {
    pub(crate) filter: cairn_core::internal::storage::route_feedback::RouteFeedbackFilter,
    pub(crate) offset: i64,
    pub(crate) limit: Option<usize>,
    pub(crate) limit_note: Option<String>,
}

fn utc(seconds: i64) -> String {
    chrono::DateTime::from_timestamp(seconds, 0)
        .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or_else(|| seconds.to_string())
}

/// One label-set row as the read renders it.
pub(crate) fn render_feedback_row(
    row: &cairn_core::internal::storage::route_feedback::RouteFeedbackRow,
) -> String {
    let event = cairn_core::routes::fact_row_uri(Some(&row.project_key), row.event_id);
    let recipient = row.recipient_thread.as_deref().unwrap_or("(refused side)");
    let mut lines = vec![format!(
        "- {event} · {} → {recipient} · event at {}",
        row.outcome,
        utc(row.event_at)
    )];
    lines.push(format!(
        "  route {} · decision {} · question {} · source {}",
        row.route_id, row.decision_node, row.question, row.source
    ));
    if let Some(question_text) = &row.question_text {
        lines.push(format!("  question text: {question_text}"));
    }
    let probability = row
        .probability
        .map(|p| format!("{p:.2}"))
        .unwrap_or_else(|| "-".into());
    lines.push(format!(
        "  pick {} ({probability}, {}, rev {}) · picks {} · addresses from {}",
        row.pick.as_deref().unwrap_or("-"),
        row.measured_by.as_deref().unwrap_or("-"),
        row.revision.as_deref().unwrap_or("-"),
        row.picks_json.as_deref().unwrap_or("-"),
        row.addresses_from
    ));
    lines.push(match row.verdict.as_deref() {
        Some(verdict) => {
            let to = row
                .reroute_to
                .as_deref()
                .map(|to| format!(" → {to}"))
                .unwrap_or_default();
            let note = row
                .note
                .as_deref()
                .map(|note| format!(" · note: {note}"))
                .unwrap_or_default();
            format!(
                "  verdict {verdict}{to} by {} at {}{note}",
                row.labelled_by.as_deref().unwrap_or("-"),
                row.labelled_at.map(utc).unwrap_or_else(|| "-".into())
            )
        }
        None => "  verdict none".to_string(),
    });
    lines.push(match (row.engagement_checked_at, row.engaged) {
        (Some(checked), Some(engaged)) => {
            let by = row
                .engaged_by
                .as_deref()
                .map(|by| format!(" by {by}"))
                .unwrap_or_default();
            format!(
                "  engaged {}{by} · checked {}",
                if engaged { "yes" } else { "no" },
                utc(checked)
            )
        }
        _ => "  engagement unchecked (judged 48 hours after the event)".to_string(),
    });
    lines.join("\n")
}

/// `cairn://p/{project}/events/feedback`: the label set, newest event first,
/// under a header counting the rows and the `unrecorded` ones among them.
pub async fn render_feedback(
    orch: &Orchestrator,
    project: &str,
    params: &[QueryParam],
    limits: cairn_core::internal::resource_support::paging::ReadLimits,
) -> Result<String, String> {
    feedback_page(orch, project, params, limits)
        .await
        .map(|page| page.body)
}

/// One counted page of the label set, which the read view continues in rows.
pub(crate) async fn feedback_page(
    orch: &Orchestrator,
    project: &str,
    params: &[QueryParam],
    limits: cairn_core::internal::resource_support::paging::ReadLimits,
) -> Result<cairn_core::internal::resource_support::paging::RecordPage, String> {
    let FeedbackQuery {
        filter,
        offset,
        limit,
        limit_note,
    } = feedback_query(project, params, limits)?;
    let db = &orch.db.local;
    let (counts, rows) = match (
        cairn_core::internal::storage::route_feedback::counts(db, &filter).await,
        cairn_core::internal::storage::route_feedback::list(db, &filter, offset, limit).await,
    ) {
        (Ok(counts), Ok(rows)) => (counts, rows),
        (Err(error), _) | (_, Err(error)) => {
            return Err(format!(
                "Reading the decision-route label set failed: {error}"
            ))
        }
    };
    let (total, unrecorded) = counts;
    let mut out = format!(
        "# Decision-route feedback\n\n{total} rows; {unrecorded} historical unrecorded rows. Events whose firing identity was evicted are counted by the sweep, not fabricated as feedback rows (the durable decision record is cairn/6317). Showing {}.\n",
        rows.len()
    );
    if let Some(note) = limit_note {
        out.push_str(&format!("\n> {note}\n"));
    }
    let mut ends = Vec::with_capacity(rows.len());
    for row in &rows {
        out.push('\n');
        out.push_str(&render_feedback_row(row));
        out.push('\n');
        ends.push(cairn_core::internal::resource_support::paging::record_end(
            &out,
        ));
    }
    Ok(cairn_core::internal::resource_support::paging::RecordPage {
        body: out,
        noun: "rows",
        offset: usize::try_from(offset).unwrap_or(0),
        limit,
        shown: rows.len(),
        total: usize::try_from(total).ok(),
        more: false,
        prelude_lines: None,
        unit_ends: Some(ends),
        continue_at: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(pairs: &[(&str, &str)]) -> Vec<QueryParam> {
        pairs
            .iter()
            .map(|(key, value)| QueryParam {
                key: (*key).into(),
                value: (*value).into(),
            })
            .collect()
    }

    #[test]
    fn list_query_accepts_exactly_its_declared_keys() {
        assert_eq!(
            parse_list_query(
                &params(&[
                    ("source", "file_changed"),
                    ("since", "10"),
                    ("from", "3"),
                    ("to", "9"),
                    ("limit", "5"),
                    ("offset", "2")
                ]),
                ReadLimits::Paged
            )
            .unwrap(),
            ListQuery {
                source: Some("file_changed".into()),
                since_ms: Some(10_000),
                from_id: Some(3),
                to_id: Some(9),
                limit: Some(5),
                offset: 2,
                matcher: None,
                scan_rows: Some(MATCH_SCAN_ROWS),
            }
        );
        // Code names no limit and gets every row, scanning all of them; a
        // model gets its default page and a bounded scan.
        let whole = parse_list_query(&[], ReadLimits::Whole).unwrap();
        assert_eq!((whole.limit, whole.scan_rows), (None, None));
        let paged = parse_list_query(&[], ReadLimits::Paged).unwrap();
        assert_eq!(paged.limit, Some(DEFAULT_LIMIT));
        assert_eq!(
            parse_list_query(&params(&[("limit", "500")]), ReadLimits::Whole)
                .unwrap()
                .limit,
            Some(500)
        );
        let parse = |pairs: &[(&str, &str)]| parse_list_query(&params(pairs), ReadLimits::Paged);
        assert!(parse(&[("from", "9"), ("to", "3")])
            .unwrap_err()
            .contains("must not exceed"));
        assert!(parse(&[("from", "x")]).is_err());
        assert!(parse(&[("grep", "x")])
            .unwrap_err()
            .contains("Unsupported query parameter 'grep'"));
        assert!(parse(&[("limit", "1"), ("limit", "2")])
            .unwrap_err()
            .contains("once"));
        // An unregistered source lists (its rows are history); only `match=`
        // over it is refused, by name.
        assert_eq!(
            parse(&[("source", "tool_called")])
                .unwrap()
                .source
                .as_deref(),
            Some("tool_called")
        );
        parse(&[("source", "tool_called"), ("match", "a:b")]).unwrap_err();
        assert!(parse(&[("source", " ")]).is_err());
        assert!(parse(&[("limit", "201")]).is_err());
    }

    #[test]
    fn match_is_a_trigger_clause_over_stored_fields_of_the_named_source() {
        let clause = parse_list_query(
            &params(&[
                ("source", "ingress"),
                ("match", "endpoint:bugs,deliveryId:bug-report:7"),
            ]),
            ReadLimits::Paged,
        )
        .unwrap()
        .matcher
        .unwrap();
        assert_eq!(
            serde_json::to_value(&clause).unwrap(),
            serde_json::json!({"fact": "ingress", "endpoint": "bugs", "deliveryId": "bug-report:7"})
        );
        let refused = |pairs: &[(&str, &str)]| {
            parse_list_query(&params(pairs), ReadLimits::Paged).unwrap_err()
        };
        assert!(refused(&[("match", "endpoint:bugs")]).contains("needs `source=`"));
        assert!(
            refused(&[("source", "ingress"), ("match", "body:x")]).contains("stored fields only")
        );
        assert!(refused(&[("source", "ingress"), ("match", "mystery:x")]).contains("unknown field"));
        assert!(refused(&[("source", "ingress"), ("match", "endpoint")]).contains("field:value"));
        assert!(refused(&[("source", "ingress"), ("match", "fact:attention")]).contains("source="));
    }

    /// A listing filtered by `match=` and a thread whose standing trigger is
    /// the same clause select exactly the same rows.
    #[tokio::test]
    async fn match_and_a_standing_trigger_agree_on_which_rows_they_select() {
        use cairn_core::ingress::consume::{consume, EndpointEvent};
        use cairn_core::routes::fixture::{orchestrator, standing_triggers};

        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        for name in ["bugs", "ci"] {
            cairn_core::ingress::upsert_endpoint(
                &db,
                &cairn_core::ingress::EndpointRecord {
                    id: format!("src_{name}"),
                    channel_id: "ch-1".into(),
                    project_id: Some("p".into()),
                    name: name.into(),
                    provider: "first-party".into(),
                    topic: Some("cairn.bugs".into()),
                    status: "active".into(),
                    granted_at: None,
                    created_at: 1,
                    revoked_at: None,
                    url: None,
                    rejected_count: 0,
                    orphaned_at: None,
                },
            )
            .await
            .unwrap();
        }
        let trigger = r#"[{"fact":"ingress","endpoint":"bugs","type":"bug.reported"}]"#;
        standing_triggers(&db, "watcher", trigger).await;
        let fixtures = [
            ("bugs", "bug.reported"),
            ("bugs", "bug.closed"),
            ("ci", "bug.reported"),
            ("bugs", "bug.reported"),
        ];
        for (n, (endpoint, event_type)) in fixtures.iter().enumerate() {
            consume(
                &orch,
                EndpointEvent {
                    relay_event_id: n as i64 + 1,
                    endpoint_id: format!("src_{endpoint}"),
                    delivery_id: None,
                    event_type: (*event_type).into(),
                    verification: Some("first-party".into()),
                    sender: None,
                    received_at: "2026-10-18T20:00:00.000Z".into(),
                    body: Ok(serde_json::json!({})),
                },
                None,
            )
            .await;
        }
        cairn_core::routes::drain_fact_log(&orch).await;

        let woken: Vec<i64> = db
            .query_all(
                "SELECT id FROM fact_log WHERE source = 'ingress' AND wakes_json LIKE '%watcher%' ORDER BY id DESC",
                (),
                |row| cairn_core::internal::storage::RowExt::i64(row, 0),
            )
            .await
            .unwrap();
        let listed = list(
            &orch,
            Some("cairn"),
            &params(&[
                ("source", "ingress"),
                ("match", "endpoint:bugs,type:bug.reported"),
            ]),
            ReadLimits::Paged,
        )
        .await
        .unwrap();
        let listed_ids: Vec<i64> = listed
            .lines()
            .filter_map(|line| line.strip_prefix("[#"))
            .filter_map(|rest| rest.split(']').next()?.parse().ok())
            .collect();
        assert_eq!(woken.len(), 2, "{listed}");
        assert_eq!(listed_ids, woken, "{listed}");
    }

    /// A row minted under a fact source since retired is history: it keeps
    /// its stored fields and record pointer, settles without being hydrated,
    /// and still renders in the listing, its own page, and the route history
    /// of the route that fired on it. The literal source and route names are
    /// the retired `thread_stream` fact and its bundled route.
    #[tokio::test]
    async fn a_row_of_a_retired_source_and_its_firing_still_render() {
        use cairn_core::routes::fixture::orchestrator;

        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        let identity = "cairn://p/cairn/ui:event:7";
        let id = cairn_core::internal::storage::insert_fact(
            &db,
            cairn_core::internal::storage::NewFact {
                project_id: Some("p".into()),
                source: "thread_stream".into(),
                identity: identity.into(),
                record_ref: identity.into(),
                record_id: Some("7".into()),
                fields_json: r#"{"project":"cairn","threadUri":"cairn://p/cairn/ui"}"#.into(),
                summary: Some("a followed turn".into()),
                presence: "away".into(),
                actor_job_id: None,
                origin_principal_json: None,
                origin_appearance_json: None,
                route_provenance: None,
                minted_at: 1_700_000_000_000,
            },
            cairn_core::internal::storage::LogDedupe::Unique,
        )
        .await
        .unwrap()
        .unwrap();
        cairn_db::storage::insert_route_firing(
            &db,
            cairn_db::storage::NewRouteFiring {
                route_id: "followed-thread-stream".into(),
                scope_key: "workspace".into(),
                project_id: Some("p".into()),
                trigger_source: "thread_stream".into(),
                fact_identity: identity.into(),
                fact_summary: Some("a followed turn".into()),
                status: "fired".into(),
                drop_reason: None,
                transforms_json: None,
                sink_kind: "channel".into(),
                sink_ref: Some("imessage:legacy".into()),
                payload_text: Some("a followed turn".into()),
                error: None,
                created_at: 1_700_000_000_000,
                fact_log_id: Some(id),
            },
        )
        .await
        .unwrap();
        // A row still pending when its source was retired settles, unmatched.
        cairn_core::routes::drain_fact_log(&orch).await;

        let listed = list(
            &orch,
            Some("cairn"),
            &params(&[("source", "thread_stream")]),
            ReadLimits::Paged,
        )
        .await
        .unwrap();
        assert!(listed.contains(&format!("[#{id}]")), "{listed}");

        let page = member(&orch, Some("cairn"), id, &[]).await.unwrap();
        assert!(page.contains("\"threadUri\""), "{page}");

        let history = super::super::routes::history(&orch, "followed-thread-stream", None)
            .await
            .unwrap();
        assert!(history.contains("· fired · thread_stream ·"), "{history}");
    }
}
