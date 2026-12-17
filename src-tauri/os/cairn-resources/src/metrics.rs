//! The project metric resources (cairn/8648): `cairn:@/metrics`, one
//! metric at `cairn:@/metrics/<name>`, a thread's `cairn:~/metrics` (the
//! collection filtered to its owner) and a node's, which says a node owns
//! none. Each renders what cairn-core `orchestrator::wakes::metrics` reports;
//! `docs/metrics.md` is the design.

use cairn_common::query::QueryParam;
use cairn_core::internal::clock::stamp;
use cairn_core::internal::orchestrator::wakes::metrics::{
    self as metrics, describe_cadence, format_value, metric_uri, DetailPage, ListFilter,
    MetricDetail, MetricView,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_db::storage::criteria::MetricCriterion;
use cairn_db::storage::metrics::{
    AlertEvent, AlertRule, HistoryPage, Metric, MetricStatus, Reading, ReadingStatus, SourceKind,
    Validation,
};
use serde_json::{json, Value};
use std::fmt::Write as _;

const LIST_DEFAULT: i64 = 50;
const LIST_MAX: i64 = 200;
const HISTORY_DEFAULT: i64 = 50;
const HISTORY_MAX: i64 = 1_000;
const LEDGER_PAGE_SIZE: usize = 50;

fn refuse_unknown(params: &[QueryParam], known: &[&str], what: &str) -> Result<(), String> {
    match params
        .iter()
        .find(|param| !known.contains(&param.key.as_str()))
    {
        Some(param) => Err(format!(
            "Unsupported query parameter for {what}: {} (accepted: {})",
            param.key,
            known.join(", ")
        )),
        None => Ok(()),
    }
}

fn value_of<'a>(params: &'a [QueryParam], key: &str) -> Option<&'a str> {
    params
        .iter()
        .find(|param| param.key == key)
        .map(|param| param.value.as_str())
}

fn wants_json(params: &[QueryParam]) -> Result<bool, String> {
    match value_of(params, "format") {
        None => Ok(false),
        Some("json") => Ok(true),
        Some(other) => Err(format!(
            "Unsupported format `{other}`: expected format=json, or omit format for Markdown"
        )),
    }
}

fn json_opt_in(params: &[QueryParam], key: &str, json: bool) -> Result<bool, String> {
    match value_of(params, key) {
        None | Some("false") => Ok(false),
        Some("" | "true") if json => Ok(true),
        Some("" | "true") => Err(format!("{key} requires format=json")),
        Some(_) => Err(format!("{key} expects true or false")),
    }
}

fn limit(params: &[QueryParam], default: i64, max: i64) -> Result<i64, String> {
    match value_of(params, "limit") {
        None => Ok(default),
        Some(raw) => raw
            .parse::<i64>()
            .ok()
            .filter(|limit| *limit >= 1)
            .map(|limit| limit.min(max))
            .ok_or_else(|| format!("limit is a whole number from 1 to {max}")),
    }
}

fn when(ms: i64) -> String {
    stamp(ms.div_euclid(1_000)).unwrap_or_else(|| ms.to_string())
}

fn rfc3339_ms(key: &str, raw: &str) -> Result<i64, String> {
    chrono::DateTime::parse_from_rfc3339(raw.trim())
        .map(|at| at.timestamp_millis())
        .map_err(|error| format!("invalid {key} \"{raw}\": {error}; write RFC 3339 with an offset"))
}

fn duration(ms: i64) -> String {
    let seconds = ms / 1_000;
    match seconds {
        s if s >= 86_400 => format!("{}d {}h", s / 86_400, (s % 86_400) / 3_600),
        s if s >= 3_600 => format!("{}h {}m", s / 3_600, (s % 3_600) / 60),
        s if s >= 60 => format!("{}m", s / 60),
        s => format!("{s}s"),
    }
}

fn with_unit(value: f64, metric: &Metric) -> String {
    match &metric.unit {
        Some(unit) => format!("{} {unit}", format_value(value)),
        None => format_value(value),
    }
}

fn describe_reading(reading: &Reading, metric: &Metric) -> String {
    let n = match reading.n {
        Some(0) => " (n = 0: no evidence)".to_string(),
        Some(n) => format!(" (n = {n})"),
        None => String::new(),
    };
    format!(
        "{} at {}{n}",
        reading
            .value
            .map(|value| with_unit(value, metric))
            .unwrap_or_default(),
        when(reading.at_ms)
    )
}

fn describe_rule(metric: &Metric) -> Option<String> {
    metric.alert.as_ref().map(|rule| {
        let run = if rule.consecutive > 1 {
            format!(" for {} readings", rule.consecutive)
        } else {
            String::new()
        };
        format!(
            "{} {}{run}",
            rule.op.as_str(),
            with_unit(rule.threshold, metric)
        )
    })
}

fn alert_state(metric: &Metric) -> String {
    match describe_rule(metric) {
        None => "no alert".to_string(),
        Some(rule) if metric.alert_state.alerting => format!("**alerting** ({rule})"),
        Some(rule) if metric.alert_state.streak > 0 => {
            format!(
                "clear, {} matching so far ({rule})",
                metric.alert_state.streak
            )
        }
        Some(rule) => format!("clear ({rule})"),
    }
}

/// Health in a few words: what a reader should look at, if anything.
fn health(view: &MetricView, now: i64) -> String {
    let metric = &view.metric;
    match metric.status {
        MetricStatus::Retired => {
            return format!(
                "retired {}",
                metric.retired_at_ms.map(when).unwrap_or_default()
            )
        }
        MetricStatus::OwnerUnavailable => {
            return format!(
                "owner unavailable since {}",
                metric.unavailable_since_ms.map(when).unwrap_or_default()
            )
        }
        MetricStatus::Active => {}
    }
    let mut notes = Vec::new();
    if let Some(state) = metrics::validation_state(metric) {
        // Neither healthy nor failing: nothing has been read.
        if metric.validation == Validation::Pending {
            return state;
        }
        notes.push(state);
    }
    if let Some(latest) = &view.latest {
        match latest.status {
            ReadingStatus::Failed => notes.push(format!(
                "last read failed: {}",
                latest.error.as_deref().unwrap_or("unknown error")
            )),
            ReadingStatus::Running => notes.push("reading now".to_string()),
            ReadingStatus::Ok => {}
        }
    }
    if metric.is_late(now) {
        notes.push(format!(
            "**late** by {}",
            duration(metric.overdue_ms(now).unwrap_or(0))
        ));
    }
    if notes.is_empty() {
        "ok".to_string()
    } else {
        notes.join("; ")
    }
}

fn reading_json(reading: &Reading) -> Value {
    json!({
        "id": reading.id,
        "status": reading.status.as_str(),
        "value": reading.value,
        "n": reading.n,
        "revision": reading.revision,
        "generation": reading.generation,
        "observedAtMs": reading.at_ms,
        "recordedAtMs": reading.recorded_at_ms,
        "startedAtMs": reading.started_at_ms,
        "completedAtMs": reading.completed_at_ms,
        "error": reading.error,
    })
}

fn rule_json(rule: &AlertRule) -> Value {
    json!({
        "comparison": rule.op.as_str(),
        "threshold": rule.threshold,
        "consecutive": rule.consecutive,
        "recipientThreadIds": rule.recipients,
    })
}

fn alert_event_json(event: &AlertEvent) -> Value {
    json!({
        "id": event.id,
        "transition": event.transition.as_str(),
        "readingId": event.reading_id,
        "readingAtMs": event.reading_at_ms,
        "recordedAtMs": event.recorded_at_ms,
        "generation": event.generation,
        "rule": rule_json(&event.rule),
    })
}

fn prediction_json(project: &str, item: &MetricCriterion) -> Result<Value, String> {
    let criterion = &item.criterion;
    let issue_number = i32::try_from(item.issue_number)
        .ok()
        .filter(|number| *number > 0)
        .ok_or_else(|| format!("prediction {} has an invalid issue number", criterion.id))?;
    let spec = criterion.spec;
    Ok(json!({
        "id": criterion.id,
        "issueNumber": item.issue_number,
        "issueTitle": item.issue_title,
        "issueUri": cairn_uri::build_issue_uri(project, issue_number),
        "createdAtMs": criterion.created_at_ms,
        "spec": {
            "comparison": spec.comparison.as_str(),
            "threshold": spec.threshold,
            "withinSeconds": spec.within_seconds,
            "starts": spec.starts.as_str(),
            "minN": spec.min_n,
            "confidence": spec.confidence,
        },
        "filed": {
            "comparison": criterion.first_comparison.as_str(),
            "threshold": criterion.first_threshold,
            "withinSeconds": criterion.first_within_seconds,
        },
        "movedSinceFiling": criterion.moved_since_filing(),
        "freeze": criterion.freeze.as_ref().map(|freeze| json!({
            "frozenAtMs": freeze.frozen_at_ms,
            "mergeCommit": freeze.merge_commit,
            "baseCommit": freeze.base_commit,
            "liveAtRaw": freeze.live_at_raw,
            "startKind": freeze.start_kind.map(|kind| kind.as_str()),
        })),
        "startAtMs": criterion.start_at_ms,
        "deadlineAtMs": criterion.deadline_at_ms,
        "metricGeneration": criterion.metric_generation,
        "state": criterion.state.as_str(),
        "reason": criterion.reason,
        "baseline": criterion.baseline.as_ref().map(|baseline| json!({
            "fromMs": baseline.from_ms,
            "toMs": baseline.to_ms,
            "value": baseline.value,
            "readings": baseline.readings,
            "failed": baseline.failed,
            "atMs": baseline.at_ms,
        })),
        "judgedValue": criterion.judged_value,
        "judgedReadings": criterion.judged_readings,
        "judgedFailed": criterion.judged_failed,
        "verdictAtMs": criterion.verdict_at_ms,
    }))
}

fn metric_json(project: &str, view: &MetricView, now: i64) -> Value {
    let metric = &view.metric;
    json!({
        "uri": metric_uri(project, &metric.name),
        "id": metric.id,
        "name": metric.name,
        "owner": view.owner_name,
        "ownerUri": view.owner_uri,
        "ownerThreadId": metric.owner_thread_id,
        "status": metric.status.as_str(),
        "unavailableSinceMs": metric.unavailable_since_ms,
        "source": metric.source.as_str(),
        "sql": metric.sql,
        "everySeconds": metric.cadence_seconds,
        "unit": metric.unit,
        "description": metric.description,
        "validation": metric.validation.as_str(),
        "validationIssue": metric.validation_issue_uri,
        "validationError": metric.validation_error,
        "generation": metric.generation,
        "createdAtMs": metric.created_at_ms,
        "updatedAtMs": metric.updated_at_ms,
        "retiredAtMs": metric.retired_at_ms,
        "dueAtMs": metric.scheduled_due_at_ms,
        "nextEligibleAtMs": metric.next_due_at_ms,
        "lastStartedAtMs": metric.last_started_at_ms,
        "overdueMs": metric.overdue_ms(now),
        "late": metric.is_late(now),
        "alert": metric.alert.as_ref().map(rule_json),
        "alerting": metric.alert_state.alerting,
        "streak": metric.alert_state.streak,
        "alertEvidenceAtMs": metric.alert_state.evidence_at_ms,
        "latestOk": view.latest_ok.as_ref().map(reading_json),
        "latestAttempt": view.latest.as_ref().map(reading_json),
    })
}

async fn read_list(
    orch: &Orchestrator,
    project: &str,
    params: &[QueryParam],
    owner: Option<String>,
    what: &str,
) -> Result<String, String> {
    let known: &[&str] = if owner.is_some() {
        &["alerting", "after", "limit", "format", "trend"]
    } else {
        &["owner", "alerting", "after", "limit", "format", "trend"]
    };
    refuse_unknown(params, known, what)?;
    let json = wants_json(params)?;
    let trend = json_opt_in(params, "trend", json)?;
    let filter = ListFilter {
        trend,
        owner: owner.or_else(|| value_of(params, "owner").map(str::to_string)),
        alerting: value_of(params, "alerting").is_some_and(|value| value != "false"),
        after: value_of(params, "after").map(str::to_string),
        limit: limit(params, LIST_DEFAULT, LIST_MAX)?,
    };
    let (views, more) = metrics::list_metrics(orch, project, &filter).await?;
    let now = metrics::now_ms();
    let next = more
        .then(|| views.last().map(|view| view.metric.name.clone()))
        .flatten();
    if json {
        return Ok(json!({
            "metrics": views.iter().map(|view| {
                let mut row = metric_json(project, view, now);
                if trend {
                    row["trend"] = view.trend.iter().map(reading_json).collect::<Vec<_>>().into();
                }
                row
            }).collect::<Vec<_>>(),
            "after": next,
        })
        .to_string());
    }
    let mut out = format!("# Metrics of {project}");
    if let Some(owner) = &filter.owner {
        let _ = write!(out, " owned by {owner}");
    }
    if filter.alerting {
        out.push_str(", alerting");
    }
    out.push_str("\n\n");
    if views.is_empty() {
        out.push_str(
            "None. Define one with write({changes:[{target:\"cairn:@/metrics\",mode:\"append\",payload:{name, sql, every} or {name, push:true}}]}); the thread that defines it owns it.\n",
        );
        return Ok(out);
    }
    out.push_str("| Metric | Owner | Latest reading | Alert | Health |\n|---|---|---|---|---|\n");
    for view in &views {
        let latest = view
            .latest_ok
            .as_ref()
            .map(|reading| describe_reading(reading, &view.metric))
            .unwrap_or_else(|| "none yet".to_string());
        let _ = writeln!(
            out,
            "| [{}]({}) | {} | {latest} | {} | {} |",
            view.metric.name,
            metric_uri(project, &view.metric.name),
            view.owner_name,
            alert_state(&view.metric),
            health(view, now)
        );
    }
    if let Some(next) = next {
        let _ = writeln!(out, "\ncontinue: add after={next}");
    }
    out.push_str("\nLatest is the newest successful reading by observed time. Late is more than two cadences behind and is never a failure. Readings are rows of metric_readings in cairn://db.\n");
    Ok(out)
}

/// `cairn:@/metrics`.
pub(crate) async fn read_project_metrics(
    orch: &Orchestrator,
    project: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    read_list(orch, project, params, None, "project metrics").await
}

/// A thread's `cairn:~/metrics`: the same collection, filtered to it.
pub(crate) async fn read_thread_metrics(
    orch: &Orchestrator,
    project: &str,
    thread: &cairn_uri::ThreadHome,
    params: &[QueryParam],
) -> Result<String, String> {
    let owner = cairn_uri::build_thread_uri(project, thread);
    read_list(orch, project, params, Some(owner), "thread metrics").await
}

/// A node's `cairn:~/metrics`.
pub(crate) fn read_node_metrics(project: &str) -> String {
    format!(
        "# Metrics\n\nAn issue's node owns no metrics: a metric is owned by a thread, which reads and is told by it. Read the project's at cairn://p/{project}/metrics, or one thread's at cairn://p/{project}/<thread>/metrics.\n"
    )
}

fn parse_cursor(params: &[QueryParam], key: &str) -> Result<Option<(i64, i64)>, String> {
    value_of(params, key)
        .map(|raw| {
            raw.split_once('.')
                .and_then(|(at, id)| Some((at.parse().ok()?, id.parse().ok()?)))
                .ok_or_else(|| {
                    format!("invalid {key} `{raw}`: use the cursor from the preceding page")
                })
        })
        .transpose()
}

fn ledger_page(
    params: &[QueryParam],
    flag: &str,
    key: &str,
    json: bool,
) -> Result<Option<HistoryPage>, String> {
    if json_opt_in(params, flag, json)? {
        Ok(Some(HistoryPage {
            before: parse_cursor(params, key)?,
            limit: LEDGER_PAGE_SIZE as i64 + 1,
            ..HistoryPage::default()
        }))
    } else if value_of(params, key).is_some() {
        Err(format!("{key} requires {flag}=true with format=json"))
    } else {
        Ok(None)
    }
}

fn finish_page<T>(
    rows: &mut Vec<T>,
    shown: usize,
    key: impl FnOnce(&T) -> (i64, i64),
) -> Option<String> {
    if rows.len() <= shown {
        return None;
    }
    rows.truncate(shown);
    rows.last().map(|row| {
        let (at, id) = key(row);
        format!("{at}.{id}")
    })
}

fn history_page(params: &[QueryParam]) -> Result<HistoryPage, String> {
    Ok(HistoryPage {
        since_ms: value_of(params, "since")
            .map(|raw| rfc3339_ms("since", raw))
            .transpose()?,
        until_ms: value_of(params, "until")
            .map(|raw| rfc3339_ms("until", raw))
            .transpose()?,
        before: parse_cursor(params, "cursor")?,
        limit: limit(params, HISTORY_DEFAULT, HISTORY_MAX)? + 1,
    })
}

/// The newest successful reading of the current definition, not the newest
/// attempt or a success retained from an older definition.
pub(super) async fn dated_reading_rows(
    conn: &cairn_db::storage::TrackedConnection,
    ids: Vec<i64>,
) -> cairn_db::storage::DbResult<Vec<(i64, String)>> {
    use cairn_core::internal::clock::stamp_millis;
    use cairn_db::storage::RowExt;
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let binds = vec!["?"; ids.len()].join(", ");
    let sql = format!(
        "SELECT m.id, m.name, m.unit, r.value, r.at_ms FROM metrics m
         LEFT JOIN metric_readings r ON r.id = (
             SELECT id FROM metric_readings
             WHERE metric_id = m.id AND generation = m.generation AND status = 'ok'
             ORDER BY at_ms DESC, id DESC LIMIT 1
         ) WHERE m.id IN ({binds})"
    );
    let values: Vec<cairn_db::turso::Value> = ids.into_iter().map(Into::into).collect();
    let mut rows = conn.query(&sql, values).await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        let id = row.i64(0)?;
        let name = crate::status::label(&row.text(1)?);
        let fact = match (row.opt_f64(3)?, row.opt_i64(4)?) {
            (Some(value), Some(at)) => match stamp_millis(at) {
                Some(at) => {
                    let unit = row
                        .opt_text(2)?
                        .map(|unit| format!(" {}", crate::status::label(&unit)))
                        .unwrap_or_default();
                    format!("{name} · {}{unit} measured {at}", format_value(value))
                }
                None => "Status unavailable: invalid measurement date.".into(),
            },
            _ => format!("{name} · no successful reading for the current definition."),
        };
        out.push((id, fact));
    }
    Ok(out)
}

/// `cairn:@/metrics/<name>`.
pub(crate) async fn read_metric(
    orch: &Orchestrator,
    project: &str,
    name: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    refuse_unknown(
        params,
        &[
            "since",
            "until",
            "limit",
            "cursor",
            "format",
            "alerts",
            "alert_cursor",
            "predictions",
            "prediction_cursor",
        ],
        "a metric",
    )?;
    let json = wants_json(params)?;
    let readings = history_page(params)?;
    let shown = (readings.limit - 1) as usize;
    let page = DetailPage {
        readings,
        alerts: ledger_page(params, "alerts", "alert_cursor", json)?,
        predictions: ledger_page(params, "predictions", "prediction_cursor", json)?,
    };
    let MetricDetail {
        view,
        readings: mut history,
        alerts,
        predictions,
    } = metrics::metric_detail(orch, project, name, page).await?;
    let cursor = finish_page(&mut history, shown, |row| (row.at_ms, row.id));
    let now = metrics::now_ms();
    if json {
        let mut document = metric_json(project, &view, now);
        document["readings"] = history.iter().map(reading_json).collect::<Vec<_>>().into();
        document["cursor"] = cursor.into();
        if let Some(mut events) = alerts {
            let cursor = finish_page(&mut events, LEDGER_PAGE_SIZE, |event| {
                (event.recorded_at_ms, event.id)
            });
            document["alerts"] = json!({
                "events": events.iter().map(alert_event_json).collect::<Vec<_>>(),
                "cursor": cursor,
                "coverageStartedAtMs": view.metric.alert_coverage_start_ms(now),
            });
        }
        if let Some(mut items) = predictions {
            let cursor = finish_page(&mut items, LEDGER_PAGE_SIZE, |item| {
                (item.criterion.created_at_ms, item.criterion.id)
            });
            let items = items
                .iter()
                .map(|item| prediction_json(project, item))
                .collect::<Result<Vec<_>, _>>()?;
            document["predictions"] = json!({ "items": items, "cursor": cursor });
        }
        return Ok(document.to_string());
    }
    Ok(render_metric(
        project,
        &view,
        &history,
        cursor.as_deref(),
        now,
    ))
}

fn render_metric(
    project: &str,
    view: &MetricView,
    history: &[Reading],
    cursor: Option<&str>,
    now: i64,
) -> String {
    let metric = &view.metric;
    let mut out = format!("# Metric {}\n\n", metric.name);
    if let Some(description) = &metric.description {
        let _ = writeln!(out, "{description}\n");
    }
    let _ = writeln!(out, "- **Owner:** {}", view.owner_name);
    let status = match metric.status {
        MetricStatus::Active => "active".to_string(),
        MetricStatus::OwnerUnavailable => format!(
            "owner unavailable since {}: not read or pushed to, alert frozen, until the operator transfers it (patch {{owner}})",
            metric.unavailable_since_ms.map(when).unwrap_or_default()
        ),
        MetricStatus::Retired => format!(
            "retired {}: kept, never read again",
            metric.retired_at_ms.map(when).unwrap_or_default()
        ),
    };
    let _ = writeln!(out, "- **Status:** {status}");
    match metric.source {
        SourceKind::Sql => {
            let _ = writeln!(
                out,
                "- **Source:** SQL on cairn://db, read as its owner every {}",
                describe_cadence(metric.cadence_seconds.unwrap_or(0))
            );
        }
        SourceKind::Push => {
            let _ = writeln!(
                out,
                "- **Source:** push (its owner or the owner's service appends readings)"
            );
        }
    }
    if let Some(unit) = &metric.unit {
        let _ = writeln!(out, "- **Unit:** {unit}");
    }
    if let Some(state) = metrics::validation_state(metric) {
        let reads = if metric.validation == Validation::Pending {
            "not read, and no reading recorded, until that boot validates it; read at once then"
        } else {
            "not read until its sql is patched"
        };
        let _ = writeln!(out, "- **Validation:** {state}; {reads}");
    }
    if metric.source == SourceKind::Sql && metric.status == MetricStatus::Active {
        if let Some(due) = metric.scheduled_due_at_ms {
            let late = match metric.overdue_ms(now) {
                Some(late) if metric.is_late(now) => format!(", **late** by {}", duration(late)),
                Some(late) => format!(", {} overdue", duration(late)),
                None => String::new(),
            };
            let _ = writeln!(out, "- **Due:** {}{late}", when(due));
        }
        if let Some(eligible) = metric.next_due_at_ms {
            let _ = writeln!(out, "- **Next eligible:** {}", when(eligible));
        }
        if let Some(started) = metric.last_started_at_ms {
            let _ = writeln!(out, "- **Last started:** {}", when(started));
        }
    }
    let latest_ok = view
        .latest_ok
        .as_ref()
        .map(|reading| describe_reading(reading, metric))
        .unwrap_or_else(|| "none yet".to_string());
    let _ = writeln!(out, "- **Latest reading:** {latest_ok}");
    if let Some(latest) = &view.latest {
        if latest.status != ReadingStatus::Ok {
            let detail = match latest.status {
                ReadingStatus::Running => format!("running since {}", when(latest.at_ms)),
                _ => format!(
                    "failed at {}: {}",
                    when(latest.at_ms),
                    latest.error.as_deref().unwrap_or("unknown error")
                ),
            };
            let _ = writeln!(out, "- **Latest attempt:** {detail}");
        }
    }
    let _ = writeln!(out, "- **Alert:** {}", alert_state(metric));
    let _ = writeln!(out, "- **Health:** {}", health(view, now));
    if let Some(sql) = &metric.sql {
        let _ = writeln!(out, "\n```sql\n{sql}\n```");
    }
    out.push_str("\n## Readings, newest first\n\n");
    if history.is_empty() {
        out.push_str("None in this range.\n");
    } else {
        out.push_str("| Observed | Status | Value | n | Revision | Gen | Recorded | Completed | Error |\n|---|---|---|---|---|---|---|---|---|\n");
        for reading in history {
            let _ = writeln!(
                out,
                "| {} | {} | {} | {} | {} | {} | {} | {} | {} |",
                when(reading.at_ms),
                reading.status.as_str(),
                reading.value.map(format_value).unwrap_or_default(),
                reading.n.map(|n| n.to_string()).unwrap_or_default(),
                reading
                    .revision
                    .as_deref()
                    .map(|r| &r[..r.len().min(12)])
                    .unwrap_or(""),
                reading.generation,
                when(reading.recorded_at_ms),
                reading.completed_at_ms.map(when).unwrap_or_default(),
                reading
                    .error
                    .as_deref()
                    .unwrap_or("")
                    .replace('|', "\\|")
                    .replace('\n', " "),
            );
        }
    }
    if let Some(cursor) = cursor {
        let _ = writeln!(out, "\ncontinue: add cursor={cursor}");
    }
    let _ = write!(
        out,
        "\nn = 0 is measured and empty, a blank n unknown; neither n = 0 nor a failed read is evidence for the alert. Readings are ordered by observed time; the alert follows live readings in the order they were accepted, so a backfilled push is history only. Gen is the definition generation a reading was taken under. Readings older than 365 days are evicted. {}\n",
        metric_uri(project, &metric.name)
    );
    out
}
