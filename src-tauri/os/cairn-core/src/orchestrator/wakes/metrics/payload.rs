//! The write payloads of `cairn:@/metrics` and `cairn:@/metrics/<name>`,
//! parsed and bounded. Nothing here reads the database: names, owners and
//! recipients are resolved, and SQL validated, by the caller.

use cairn_db::storage::metrics::{
    metric_name_refusal, AlertOp, Push, MAX_CADENCE_SECONDS, MAX_CONSECUTIVE, MAX_PUSH_AGE_MS,
    MAX_RECIPIENTS, MAX_TEXT_BYTES, MAX_UNIT_BYTES, MIN_CADENCE_SECONDS,
};
use serde_json::{Map, Value};

/// An alert rule as written: recipients are thread addresses, unresolved.
#[derive(Debug, Clone, PartialEq)]
pub struct AlertSpec {
    pub comparison: AlertOp,
    pub threshold: f64,
    pub consecutive: i64,
    pub recipients: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SourceSpec {
    Sql {
        sql: String,
        cadence_seconds: i64,
        issue: Option<String>,
    },
    Push,
}

/// `append` to the collection.
#[derive(Debug, Clone, PartialEq)]
pub struct Definition {
    pub name: String,
    pub source: SourceSpec,
    pub unit: Option<String>,
    pub description: Option<String>,
    pub alert: Option<AlertSpec>,
    /// The owning thread's address; the operator's to give, never an agent's.
    pub owner: Option<String>,
}

/// `patch` of one metric. `Some(None)` clears a nullable field.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Patch {
    pub sql: Option<String>,
    pub cadence_seconds: Option<i64>,
    pub unit: Option<Option<String>>,
    pub description: Option<Option<String>>,
    pub issue: Option<Option<String>>,
    pub alert: Option<Option<AlertSpec>>,
    pub owner: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ItemPatch {
    Change(Patch),
    Retire,
}

/// A parse and the spellings it mapped, each one `Adjusted:` line.
#[derive(Debug, Clone, PartialEq)]
pub struct Parsed<T> {
    pub value: T,
    pub adjusted: Vec<String>,
}

const DEFINITION_KEYS: &[&str] = &[
    "name",
    "sql",
    "push",
    "every",
    "unit",
    "description",
    "issue",
    "alert",
    "owner",
];
const PATCH_KEYS: &[&str] = &[
    "sql",
    "every",
    "unit",
    "description",
    "issue",
    "alert",
    "owner",
    "retire",
];
const PUSH_KEYS: &[&str] = &["value", "n", "at", "revision"];
const ALERT_KEYS: &[&str] = &["comparison", "threshold", "consecutive", "recipients"];
/// Source kinds tenet 1509 names that this step does not read yet.
const FUTURE_SOURCES: &[&str] = &["command", "external", "source"];
/// Alert spellings with one meaning, mapped with an `Adjusted:` line.
/// `comparison` is the word a success criterion uses too.
const ALERT_ALIASES: &[(&str, &str)] = &[
    ("op", "comparison"),
    ("for", "consecutive"),
    ("tell", "recipients"),
];

fn object<'a>(value: &'a Value, what: &str) -> Result<&'a Map<String, Value>, String> {
    value
        .as_object()
        .ok_or_else(|| format!("{what} is an object"))
}

fn refuse_unknown(map: &Map<String, Value>, known: &[&str], what: &str) -> Result<(), String> {
    match map.keys().find(|key| !known.contains(&key.as_str())) {
        Some(key) => Err(format!(
            "{what} does not take `{key}`; its keys are {}",
            known.join(", ")
        )),
        None => Ok(()),
    }
}

/// A present string, trimmed and bounded; `Ok(None)` when absent.
fn text(map: &Map<String, Value>, key: &str, max: usize) -> Result<Option<String>, String> {
    match map.get(key) {
        None => Ok(None),
        Some(Value::String(value)) if !value.trim().is_empty() => {
            let value = value.trim();
            if value.len() > max {
                return Err(format!("{key} is {} bytes; at most {max}", value.len()));
            }
            Ok(Some(value.to_string()))
        }
        Some(_) => Err(format!("{key} is a non-empty string")),
    }
}

/// A nullable string for a patch: absent, `null` (clear), or a value.
fn nullable_text(
    map: &Map<String, Value>,
    key: &str,
    max: usize,
) -> Result<Option<Option<String>>, String> {
    match map.get(key) {
        Some(Value::Null) => Ok(Some(None)),
        _ => Ok(text(map, key, max)?.map(Some)),
    }
}

/// `every` as whole seconds, within a service schedule's bounds.
pub fn parse_every(raw: &str) -> Result<i64, String> {
    let ms = cairn_core_base::duration::parse_duration_ms(raw.trim()).map_err(|error| {
        format!("invalid every \"{raw}\": {error}; write e.g. \"5m\" or \"1h\"")
    })?;
    let seconds = i64::try_from(ms / 1_000).map_err(|_| "every is too large".to_string())?;
    if !(MIN_CADENCE_SECONDS..=MAX_CADENCE_SECONDS).contains(&seconds) {
        return Err(format!(
            "every is {seconds} s; a metric is read every 5 minutes at most often and every 30 days at least"
        ));
    }
    Ok(seconds)
}

fn parse_alert(value: &Value) -> Result<Parsed<AlertSpec>, String> {
    let map = object(value, "alert")?;
    let mut map = map.clone();
    let mut adjusted = Vec::new();
    for (alias, canonical) in ALERT_ALIASES {
        if let Some(found) = map.remove(*alias) {
            if map.contains_key(*canonical) {
                return Err(format!(
                    "alert gives both `{alias}` and `{canonical}`; give `{canonical}` alone"
                ));
            }
            adjusted.push(format!("alert.{alias} → alert.{canonical}"));
            map.insert((*canonical).to_string(), found);
        }
    }
    refuse_unknown(&map, ALERT_KEYS, "alert")?;
    let comparison = match map.get("comparison") {
        Some(Value::String(op)) => AlertOp::parse(op.trim())
            .map_err(|_| format!("alert.comparison `{op}` is not one of <, <=, >, >=, ="))?,
        _ => return Err("alert needs comparison: one of <, <=, >, >=, =".to_string()),
    };
    let threshold = map
        .get("threshold")
        .and_then(Value::as_f64)
        .filter(|threshold| threshold.is_finite())
        .ok_or("alert needs threshold: a finite number")?;
    let consecutive = match map.get("consecutive") {
        None | Some(Value::Null) => 1,
        Some(value) => value
            .as_i64()
            .filter(|count| (1..=MAX_CONSECUTIVE).contains(count))
            .ok_or("alert.consecutive is a whole number from 1 to 1000")?,
    };
    let recipients = match map.get("recipients") {
        None | Some(Value::Null) => None,
        Some(Value::String(one)) => {
            adjusted.push("alert.recipients \"…\" → [\"…\"]".to_string());
            Some(vec![one.trim().to_string()])
        }
        Some(Value::Array(list)) => {
            let mut out: Vec<String> = Vec::new();
            for entry in list {
                let uri = entry
                    .as_str()
                    .map(str::trim)
                    .filter(|uri| !uri.is_empty())
                    .ok_or("alert.recipients is a list of thread addresses")?;
                if !out.iter().any(|seen| seen == uri) {
                    out.push(uri.to_string());
                }
            }
            if out.is_empty() || out.len() > MAX_RECIPIENTS {
                return Err(format!(
                    "alert.recipients names 1 to {MAX_RECIPIENTS} threads (omit it to tell the owner)"
                ));
            }
            Some(out)
        }
        Some(_) => return Err("alert.recipients is a list of thread addresses".to_string()),
    };
    Ok(Parsed {
        value: AlertSpec {
            comparison,
            threshold,
            consecutive,
            recipients,
        },
        adjusted,
    })
}

fn sql_text(map: &Map<String, Value>) -> Result<Option<String>, String> {
    text(map, "sql", MAX_TEXT_BYTES)
}

/// An `append` to `cairn:@/metrics`: `{name, sql, every, unit?, description?,
/// issue?, alert?}` or `{name, push:true, unit?, description?, alert?}`, with
/// `owner` the operator's alone.
pub fn parse_definition(payload: &Value) -> Result<Parsed<Definition>, String> {
    let map = object(payload, "a metric definition")?;
    if let Some(kind) = FUTURE_SOURCES.iter().find(|key| map.contains_key(**key)) {
        return Err(format!(
            "`{kind}` names a source this step does not read; a metric is read from SQL (sql + every) or told by push (push:true)"
        ));
    }
    refuse_unknown(map, DEFINITION_KEYS, "a metric definition")?;
    let name = text(map, "name", usize::MAX)?.ok_or("a metric definition needs a name")?;
    if let Some(refusal) = metric_name_refusal(&name) {
        return Err(refusal);
    }
    let push = match map.get("push") {
        None | Some(Value::Bool(false)) => false,
        Some(Value::Bool(true)) => true,
        Some(_) => return Err("push is true for a metric that is told its readings".to_string()),
    };
    let sql = sql_text(map)?;
    let every = text(map, "every", 64)?;
    let issue = text(map, "issue", 512)?;
    let source = match (sql, push) {
        (Some(_), true) => {
            return Err("a metric is read from sql or told by push, not both".to_string())
        }
        (None, false) => {
            return Err(
                "a metric needs a source: sql (with every) to be read on a schedule, or push:true to be told its readings"
                    .to_string(),
            )
        }
        (Some(sql), false) => SourceSpec::Sql {
            sql,
            cadence_seconds: parse_every(
                every
                    .as_deref()
                    .ok_or("an SQL metric needs every: how often it is read, e.g. \"5m\"")?,
            )?,
            issue,
        },
        (None, true) => {
            if every.is_some() || issue.is_some() {
                return Err(
                    "every and issue belong to an SQL metric; a push metric is read when it is told"
                        .to_string(),
                );
            }
            SourceSpec::Push
        }
    };
    let (alert, adjusted) = match map.get("alert") {
        None | Some(Value::Null) => (None, Vec::new()),
        Some(value) => {
            let parsed = parse_alert(value)?;
            (Some(parsed.value), parsed.adjusted)
        }
    };
    Ok(Parsed {
        value: Definition {
            name,
            source,
            unit: text(map, "unit", MAX_UNIT_BYTES)?,
            description: text(map, "description", MAX_TEXT_BYTES)?,
            alert,
            owner: text(map, "owner", 512)?,
        },
        adjusted,
    })
}

/// A `patch` of `cairn:@/metrics/<name>`: a non-empty subset of `{sql,
/// every, unit, description, issue, alert, owner}`, or `{retire:true}` alone.
pub fn parse_patch(payload: &Value) -> Result<Parsed<ItemPatch>, String> {
    let map = object(payload, "a metric patch")?;
    refuse_unknown(map, PATCH_KEYS, "a metric patch")?;
    if let Some(retire) = map.get("retire") {
        if retire != &Value::Bool(true) || map.len() > 1 {
            return Err(
                "retire is {retire:true} alone: it stops the metric for good and keeps its readings"
                    .to_string(),
            );
        }
        return Ok(Parsed {
            value: ItemPatch::Retire,
            adjusted: Vec::new(),
        });
    }
    if map.is_empty() {
        return Err(format!(
            "a metric patch names at least one of {}",
            PATCH_KEYS.join(", ")
        ));
    }
    if map.get("sql") == Some(&Value::Null) || map.get("every") == Some(&Value::Null) {
        return Err("an SQL metric's sql and every can be replaced, not cleared".to_string());
    }
    let (alert, adjusted) = match map.get("alert") {
        None => (None, Vec::new()),
        Some(Value::Null) => (Some(None), Vec::new()),
        Some(value) => {
            let parsed = parse_alert(value)?;
            (Some(Some(parsed.value)), parsed.adjusted)
        }
    };
    Ok(Parsed {
        value: ItemPatch::Change(Patch {
            sql: sql_text(map)?,
            cadence_seconds: text(map, "every", 64)?
                .map(|every| parse_every(&every))
                .transpose()?,
            unit: nullable_text(map, "unit", MAX_UNIT_BYTES)?,
            description: nullable_text(map, "description", MAX_TEXT_BYTES)?,
            issue: nullable_text(map, "issue", 512)?,
            alert,
            owner: text(map, "owner", 512)?,
        }),
        adjusted,
    })
}

/// An `append` to `cairn:@/metrics/<name>`: one pushed reading `{value, n?,
/// at?, revision?}`.
pub fn parse_push(payload: &Value, now_ms: i64) -> Result<Push, String> {
    let map = object(payload, "a pushed reading")?;
    refuse_unknown(map, PUSH_KEYS, "a pushed reading")?;
    let value = match map.get("value") {
        Some(Value::Number(number)) => number
            .as_f64()
            .filter(|value| value.is_finite())
            .ok_or("value is a finite number")?,
        Some(_) => return Err("value is a finite number, not a string or null".to_string()),
        None => return Err("a pushed reading needs value: a finite number".to_string()),
    };
    let n = match map.get("n") {
        None | Some(Value::Null) => None,
        Some(count) => Some(
            count
                .as_i64()
                .filter(|count| *count >= 0)
                .ok_or("n is a whole number of events, 0 or more (omit it when unknown)")?,
        ),
    };
    let at_ms = match map.get("at") {
        None | Some(Value::Null) => None,
        Some(Value::String(at)) => {
            let at_ms = chrono::DateTime::parse_from_rfc3339(at.trim())
                .map_err(|error| {
                    format!("invalid at \"{at}\": {error}; write RFC 3339 with an offset, e.g. 2026-12-08T12:00:00-08:00")
                })?
                .timestamp_millis();
            if at_ms > now_ms {
                return Err(format!("at \"{at}\" is in the future"));
            }
            if now_ms - at_ms > MAX_PUSH_AGE_MS {
                return Err(format!(
                    "at \"{at}\" is more than 365 days ago, past what readings are kept for"
                ));
            }
            Some(at_ms)
        }
        Some(_) => return Err("at is an RFC 3339 timestamp string".to_string()),
    };
    let revision = match map.get("revision") {
        None | Some(Value::Null) => None,
        Some(Value::String(revision)) => {
            let revision = revision.trim();
            let hex = revision
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
            if !hex || !matches!(revision.len(), 40 | 64) {
                return Err(format!(
                    "revision `{revision}` is not a full commit id: 40 or 64 lowercase hexadecimal characters"
                ));
            }
            Some(revision.to_string())
        }
        Some(_) => return Err("revision is a commit id string".to_string()),
    };
    Ok(Push {
        value,
        n,
        at_ms,
        revision,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const NOW: i64 = 1_800_000_000_000;

    #[test]
    fn the_acceptance_definition_parses() {
        let parsed = parse_definition(&json!({
            "name": "execution.queue-wait-p95",
            "every": "5m",
            "unit": "seconds",
            "sql": "SELECT 1.0, 0",
            "alert": {"comparison": ">", "threshold": 600, "consecutive": 2,
                      "recipients": ["cairn://p/cairn/execution"]}
        }))
        .unwrap();
        assert!(parsed.adjusted.is_empty());
        assert_eq!(
            parsed.value.source,
            SourceSpec::Sql {
                sql: "SELECT 1.0, 0".into(),
                cadence_seconds: 300,
                issue: None
            }
        );
        let alert = parsed.value.alert.unwrap();
        assert_eq!(
            (alert.comparison, alert.threshold, alert.consecutive),
            (AlertOp::Gt, 600.0, 2)
        );
    }

    #[test]
    fn one_meaning_spellings_are_adjusted_and_conflicts_refused() {
        let parsed = parse_definition(&json!({
            "name": "m", "push": true,
            "alert": {"op": "<", "threshold": 1, "for": 3, "tell": "cairn://p/cairn/storage"}
        }))
        .unwrap();
        assert_eq!(parsed.adjusted.len(), 4, "{:?}", parsed.adjusted);
        assert!(
            parsed
                .adjusted
                .contains(&"alert.op → alert.comparison".to_string()),
            "{:?}",
            parsed.adjusted
        );
        let alert = parsed.value.alert.unwrap();
        assert_eq!(
            alert.recipients,
            Some(vec!["cairn://p/cairn/storage".into()])
        );
        assert_eq!(alert.consecutive, 3);
        let conflict = parse_definition(&json!({
            "name": "m", "push": true, "alert": {"comparison": "<", "op": ">", "threshold": 1}
        }))
        .unwrap_err();
        assert!(conflict.contains("both"), "{conflict}");
    }

    #[test]
    fn definitions_that_cannot_be_read_are_refused() {
        for (payload, why) in [
            (json!({"name": "m"}), "needs a source"),
            (
                json!({"name": "m", "push": true, "sql": "SELECT 1"}),
                "not both",
            ),
            (json!({"name": "m", "sql": "SELECT 1"}), "needs every"),
            (
                json!({"name": "m", "sql": "SELECT 1", "every": "1m"}),
                "5 minutes",
            ),
            (
                json!({"name": "m", "sql": "SELECT 1", "every": "31d"}),
                "30 days",
            ),
            (
                json!({"name": "m", "push": true, "every": "5m"}),
                "belong to an SQL metric",
            ),
            (json!({"name": "M", "push": true}), "not a metric name"),
            (json!({"name": "m", "command": "bun test"}), "does not read"),
            (
                json!({"name": "m", "push": true, "cadence": "5m"}),
                "does not take",
            ),
            (
                json!({"name": "m", "push": true, "alert": {"comparison": "!=", "threshold": 1}}),
                "not one of",
            ),
            (
                json!({"name": "m", "push": true, "alert": {"comparison": "<", "threshold": 1, "consecutive": 0}}),
                "1 to 1000",
            ),
            (
                json!({"name": "m", "push": true, "alert": {"comparison": "<", "threshold": 1, "recipients": []}}),
                "1 to 20",
            ),
        ] {
            let error = parse_definition(&payload).unwrap_err();
            assert!(error.contains(why), "{payload}: {error}");
        }
    }

    #[test]
    fn a_patch_changes_clears_or_retires() {
        let parsed = parse_patch(&json!({"unit": null, "alert": null, "every": "1h"})).unwrap();
        let ItemPatch::Change(patch) = parsed.value else {
            panic!()
        };
        assert_eq!(patch.unit, Some(None));
        assert_eq!(patch.alert, Some(None));
        assert_eq!(patch.cadence_seconds, Some(3_600));
        assert_eq!(
            parse_patch(&json!({"retire": true})).unwrap().value,
            ItemPatch::Retire
        );
        for payload in [
            json!({}),
            json!({"retire": true, "unit": "s"}),
            json!({"sql": null}),
            json!({"name": "x"}),
        ] {
            assert!(parse_patch(&payload).is_err(), "{payload}");
        }
    }

    #[test]
    fn a_push_is_finite_counted_dated_and_attributed() {
        let push = parse_push(
            &json!({"value": 3.5, "n": 0, "at": "2027-01-15T00:00:00Z", "revision": "a".repeat(40)}),
            NOW,
        )
        .unwrap();
        assert_eq!((push.value, push.n), (3.5, Some(0)));
        assert!(push.at_ms.is_some());
        for payload in [
            json!({}),
            json!({"value": "3"}),
            json!({"value": null}),
            json!({"value": 1, "n": -1}),
            json!({"value": 1, "n": 1.5}),
            json!({"value": 1, "at": "2030-01-01T00:00:00Z"}),
            json!({"value": 1, "at": "2020-01-01T00:00:00Z"}),
            json!({"value": 1, "at": "yesterday"}),
            json!({"value": 1, "revision": "abc"}),
            json!({"value": 1, "revision": "A".repeat(40)}),
            json!({"value": 1, "weight": 2}),
        ] {
            assert!(parse_push(&payload, NOW).is_err(), "{payload}");
        }
    }
}
