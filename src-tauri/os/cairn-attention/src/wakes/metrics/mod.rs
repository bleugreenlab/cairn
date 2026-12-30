mod definitions;
mod delivery;
mod evaluation;
pub mod payload;
mod views;

pub use definitions::*;
pub use delivery::*;
pub use evaluation::*;
pub use payload::{AlertSpec, Definition, ItemPatch, SourceSpec};
pub use views::*;

use crate::wakes::measures;
use cairn_db::storage::metrics::{
    AlertRule, Metric, MetricStatus, SourceKind, Transition, Validation,
};
use cairn_db::storage::TypedRows;
use cairn_db::turso::Value;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::OnceLock;
use tokio::sync::Notify;

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub fn metric_uri(project_key: &str, name: &str) -> String {
    cairn_uri::build_project_metric_uri(project_key, name)
}

pub fn scheduler_wake() -> &'static Notify {
    static WAKE: OnceLock<Notify> = OnceLock::new();
    WAKE.get_or_init(Notify::new)
}

static BLOCKED_UNTIL_MS: AtomicI64 = AtomicI64::new(0);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Actor {
    Operator,
    Thread { id: String, name: String },
}

impl Actor {
    #[doc(hidden)]
    pub fn may_change(&self, metric: &Metric) -> bool {
        match self {
            Actor::Operator => true,
            Actor::Thread { id, .. } => metric.owner_thread_id.as_deref() == Some(id),
        }
    }
}

pub fn reading_from_rows(rows: &TypedRows) -> Result<(f64, Option<i64>), String> {
    const SHAPE: &str = "a metric's query returns exactly one row: a finite number, then optionally a count of the events it rests on, and nothing else";
    if !(1..=2).contains(&rows.columns.len()) {
        return Err(format!(
            "it returned {} columns; {SHAPE}",
            rows.columns.len()
        ));
    }
    let row = match (rows.rows.as_slice(), rows.more) {
        ([row], false) => row,
        ([], _) => return Err(format!("it returned no rows; {SHAPE}")),
        _ => return Err(format!("it returned more than one row; {SHAPE}")),
    };
    let value = match &row[0] {
        Value::Integer(value) => *value as f64,
        Value::Real(value) if value.is_finite() => *value,
        Value::Real(_) => return Err(format!("its value is not finite; {SHAPE}")),
        Value::Null => return Err(format!("its value is NULL; {SHAPE}")),
        Value::Text(text) => return Err(format!("its value is the text {text:?}; {SHAPE}")),
        Value::Blob(_) => return Err(format!("its value is a blob; {SHAPE}")),
    };
    let n = match row.get(1) {
        None | Some(Value::Null) => None,
        Some(Value::Integer(n)) if *n >= 0 => Some(*n),
        Some(Value::Real(n)) if *n >= 0.0 && n.fract() == 0.0 && *n < 9.0e15 => Some(*n as i64),
        Some(other) => {
            return Err(format!(
                "its count is {other:?}, not a whole number of 0 or more; {SHAPE}"
            ))
        }
    };
    Ok((value, n))
}

pub fn format_value(value: f64) -> String {
    if value.fract() == 0.0 && value.abs() < 1e15 {
        format!("{}", value as i64)
    } else {
        format!("{value}")
    }
}

fn with_unit(value: f64, unit: Option<&str>) -> String {
    match unit {
        Some(unit) => format!("{} {unit}", format_value(value)),
        None => format_value(value),
    }
}

pub fn alert_message(
    metric: &Metric,
    rule: &AlertRule,
    value: f64,
    transition: Transition,
    uri: &str,
) -> String {
    let unit = metric.unit.as_deref();
    let threshold = with_unit(rule.threshold, unit);
    let reading = with_unit(value, unit);
    match transition {
        Transition::Onset => {
            let run = if rule.consecutive > 1 {
                format!(" for {} consecutive readings", rule.consecutive)
            } else {
                String::new()
            };
            format!(
                "{} is {reading}, {} {threshold}{run}. {uri}",
                metric.name,
                rule.op.phrase()
            )
        }
        Transition::Recovery => format!(
            "{} recovered: {reading}, no longer {} {threshold}. {uri}",
            metric.name,
            rule.op.phrase()
        ),
    }
}

pub fn alert_key(
    metric_id: i64,
    reading_id: i64,
    transition: Transition,
    thread_id: &str,
) -> String {
    format!(
        "metric:{metric_id}:{reading_id}:{}:{thread_id}",
        transition.as_str()
    )
}

#[doc(hidden)]
pub fn schedule_phrase(source: SourceKind, cadence: Option<i64>, validation: Validation) -> String {
    match (source, cadence) {
        (SourceKind::Sql, Some(cadence)) if validation == Validation::Pending => {
            format!("read every {} once validated", describe_cadence(cadence))
        }
        (SourceKind::Sql, Some(cadence)) => {
            format!("read every {}, first now", describe_cadence(cadence))
        }
        _ => "told by push: append {value, n?, at?, revision?} to it".to_string(),
    }
}

#[doc(hidden)]
pub const PENDING_READS: &str = "It is not read, and records no reading, until that boot validates it; it is read at once then.";

pub fn validation_state(metric: &Metric) -> Option<String> {
    let issue = metric
        .validation_issue_uri
        .as_deref()
        .map(measures::issue_label)
        .unwrap_or_else(|| "its issue".to_string());
    match metric.validation {
        Validation::Validated => None,
        Validation::Pending => Some(format!("waiting for a build that contains {issue}")),
        Validation::Failed => Some(format!(
            "**invalid** on a build containing {issue}: {}",
            metric
                .validation_error
                .as_deref()
                .unwrap_or("unknown error")
        )),
    }
}

pub fn describe_cadence(seconds: i64) -> String {
    match seconds {
        s if s % 86_400 == 0 => format!("{}d", s / 86_400),
        s if s % 3_600 == 0 => format!("{}h", s / 3_600),
        s if s % 60 == 0 => format!("{}m", s / 60),
        s => format!("{s}s"),
    }
}

pub fn wake_scheduler() {
    BLOCKED_UNTIL_MS.store(0, Ordering::Release);
    scheduler_wake().notify_one();
}
