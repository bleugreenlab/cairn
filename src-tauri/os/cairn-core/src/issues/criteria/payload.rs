//! The `success` key of an issue create or patch, parsed and bounded. Nothing
//! here reads the database: whether a metric exists, and what an edit does to
//! a stored criterion, are the caller's.

use cairn_db::storage::criteria::{Starts, MAX_WITHIN_SECONDS, MIN_WITHIN_SECONDS};
use cairn_db::storage::metrics::{metric_name_refusal, AlertOp};
use serde_json::{Map, Value};

/// The payload key, and the spellings with only its meaning.
pub const SUCCESS_KEY: &str = "success";
pub const SUCCESS_ALIASES: &[&str] = &["criteria", "success_criteria"];

const CRITERION_KEYS: &[&str] = &[
    "metric",
    "comparison",
    "threshold",
    "within",
    "starts",
    "min_n",
    "confidence",
    "withdraw",
];
const CRITERION_ALIASES: &[(&str, &str)] = &[("op", "comparison")];

/// One criterion as written. On a patch an existing criterion takes only the
/// fields given; a new one needs `comparison`, `threshold` and `within`.
/// `Some(None)` clears an optional field.
#[derive(Debug, Clone, PartialEq)]
pub struct CriterionInput {
    pub metric: String,
    pub comparison: Option<AlertOp>,
    pub threshold: Option<f64>,
    pub within_seconds: Option<i64>,
    pub starts: Option<Starts>,
    pub min_n: Option<Option<i64>>,
    pub confidence: Option<Option<f64>>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum CriterionEdit {
    Upsert(CriterionInput),
    Withdraw { metric: String },
}

impl CriterionEdit {
    pub fn metric(&self) -> &str {
        match self {
            Self::Upsert(input) => &input.metric,
            Self::Withdraw { metric } => metric,
        }
    }
}

/// A parse and the spellings it mapped, each an `Adjusted:` entry.
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedSuccess {
    pub value: Vec<CriterionEdit>,
    pub prose: Vec<String>,
    pub adjusted: Vec<String>,
}

/// Take the `success` value out of an issue payload, under its own key or a
/// spelling with only its meaning. `None` when the payload names none.
pub fn take_success(payload: &Map<String, Value>) -> Result<Option<ParsedSuccess>, String> {
    let mut found: Vec<&str> = std::iter::once(SUCCESS_KEY)
        .chain(SUCCESS_ALIASES.iter().copied())
        .filter(|key| payload.contains_key(*key))
        .collect();
    let Some(key) = found.pop() else {
        return Ok(None);
    };
    if let Some(other) = found.first() {
        return Err(format!(
            "the payload gives both `{other}` and `{key}`; give `{SUCCESS_KEY}` alone"
        ));
    }
    let mut parsed = parse_success(&payload[key])?;
    if key != SUCCESS_KEY && !parsed.value.is_empty() {
        parsed.adjusted.insert(0, format!("{key} → {SUCCESS_KEY}"));
    }
    Ok(Some(parsed))
}

/// Separate prose acceptance text from executable criteria.
pub fn parse_success(value: &Value) -> Result<ParsedSuccess, String> {
    let mut adjusted = Vec::new();
    let entries: Vec<&Value> = match value {
        Value::Array(list) => list.iter().collect(),
        Value::String(_) => vec![value],
        Value::Object(_) => {
            adjusted.push("success {…} → [{…}]".to_string());
            vec![value]
        }
        _ => {
            return Err(
                "success is a list of criteria: [{metric, comparison, threshold, within, starts?, min_n?, confidence?}]"
                    .to_string(),
            )
        }
    };
    if entries.is_empty() {
        return Err(
            "success names at least one criterion (withdraw one with {metric, withdraw:true})"
                .to_string(),
        );
    }
    let mut edits: Vec<CriterionEdit> = Vec::new();
    let mut prose = Vec::new();
    for (index, entry) in entries.into_iter().enumerate() {
        if let Some(text) = entry.as_str() {
            prose.push(text.to_owned());
            continue;
        }
        let where_ = format!("success[{index}]");
        let edit = parse_criterion(entry, &where_, &mut adjusted)?;
        if edits.iter().any(|seen| seen.metric() == edit.metric()) {
            return Err(format!(
                "{where_} names {} again; an issue carries one criterion per metric",
                edit.metric()
            ));
        }
        edits.push(edit);
    }
    Ok(ParsedSuccess {
        value: edits,
        prose,
        adjusted,
    })
}

fn parse_criterion(
    value: &Value,
    where_: &str,
    adjusted: &mut Vec<String>,
) -> Result<CriterionEdit, String> {
    let mut map = value
        .as_object()
        .ok_or_else(|| format!("{where_} must be a criterion object or prose string, got {value}"))?
        .clone();
    for (alias, canonical) in CRITERION_ALIASES {
        if let Some(found) = map.remove(*alias) {
            if map.contains_key(*canonical) {
                return Err(format!(
                    "{where_} gives both `{alias}` and `{canonical}`; give `{canonical}` alone"
                ));
            }
            adjusted.push(format!("{where_}.{alias} → {where_}.{canonical}"));
            map.insert((*canonical).to_string(), found);
        }
    }
    if let Some(key) = map
        .keys()
        .find(|key| !CRITERION_KEYS.contains(&key.as_str()))
    {
        return Err(format!(
            "{where_} does not take `{key}` (got {}); a criterion's keys are {}",
            map[key],
            CRITERION_KEYS.join(", ")
        ));
    }
    let metric = match map.get("metric") {
        Some(Value::String(name)) => name.trim().to_string(),
        Some(value) => {
            return Err(format!(
                "{where_}.metric must be a project metric name, got {value}"
            ))
        }
        None => return Err(format!("{where_} needs metric: a project metric's name")),
    };
    if let Some(refusal) = metric_name_refusal(&metric) {
        return Err(format!("{where_}.metric: {refusal}"));
    }
    match map.get("withdraw") {
        None | Some(Value::Bool(false)) => {}
        Some(Value::Bool(true)) => {
            if map.len() > 2 {
                return Err(format!(
                    "{where_} withdraws {metric}: give {{metric, withdraw:true}} alone"
                ));
            }
            return Ok(CriterionEdit::Withdraw { metric });
        }
        Some(value) => return Err(format!("{where_}.withdraw must be a boolean, got {value}")),
    }
    let comparison = match map.get("comparison") {
        None => None,
        Some(Value::String(op)) => Some(
            AlertOp::parse(op.trim())
                .map_err(|_| format!("{where_}.comparison `{op}` is not one of <, <=, >, >=, ="))?,
        ),
        Some(value) => {
            return Err(format!(
                "{where_}.comparison must be one of <, <=, >, >=, =, got {value}"
            ))
        }
    };
    let threshold = match map.get("threshold") {
        None => None,
        Some(value) => Some(
            value
                .as_f64()
                .filter(|threshold| threshold.is_finite())
                .ok_or_else(|| {
                    format!("{where_}.threshold must be a finite number, got {value}")
                })?,
        ),
    };
    let within_seconds = match map.get("within") {
        None => None,
        Some(Value::String(raw)) => {
            Some(parse_within(raw).map_err(|why| format!("{where_}.{why}"))?)
        }
        Some(value) => {
            return Err(format!(
                "{where_}.within must be a duration such as \"14d\" or \"36h\", got {value}"
            ))
        }
    };
    let starts =
        match map.get("starts") {
            None => None,
            Some(Value::String(raw)) => Some(Starts::parse(raw.trim()).map_err(|_| {
                format!("{where_}.starts `{raw}` is not one of live, merge, revision")
            })?),
            Some(value) => {
                return Err(format!(
                    "{where_}.starts must be one of live, merge, revision, got {value}"
                ))
            }
        };
    let min_n = match map.get("min_n") {
        None => None,
        Some(Value::Null) => Some(None),
        Some(value) => Some(Some(value.as_i64().filter(|n| *n >= 1).ok_or_else(
            || format!("{where_}.min_n must be a whole number of at least 1, got {value}"),
        )?)),
    };
    let confidence = match map.get("confidence") {
        None => None,
        Some(Value::Null) => Some(None),
        Some(value) => Some(Some(
            value
                .as_f64()
                .filter(|c| (0.0..=1.0).contains(c))
                .ok_or_else(|| {
                    format!("{where_}.confidence must be a number from 0 to 1, got {value}")
                })?,
        )),
    };
    Ok(CriterionEdit::Upsert(CriterionInput {
        metric,
        comparison,
        threshold,
        within_seconds,
        starts,
        min_n,
        confidence,
    }))
}

/// `within` as whole seconds, between an hour and 180 days.
pub fn parse_within(raw: &str) -> Result<i64, String> {
    let ms = cairn_core_base::duration::parse_duration_ms(raw.trim()).map_err(|error| {
        format!("within \"{raw}\" is not a duration: {error}; write e.g. \"14d\" or \"36h\"")
    })?;
    let seconds = i64::try_from(ms / 1_000).map_err(|_| format!("within {raw:?} is too long"))?;
    if !(MIN_WITHIN_SECONDS..=MAX_WITHIN_SECONDS).contains(&seconds) {
        return Err(format!(
            "within {raw:?} is out of range; a criterion is judged over an hour at least and 180 days at most"
        ));
    }
    Ok(seconds)
}

/// A window as a person writes it: `14d`, `36h`, `90m`.
pub fn describe_within(seconds: i64) -> String {
    match seconds {
        s if s % 86_400 == 0 => format!("{}d", s / 86_400),
        s if s % 3_600 == 0 => format!("{}h", s / 3_600),
        s if s % 60 == 0 => format!("{}m", s / 60),
        s => format!("{s}s"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn take(payload: Value) -> Result<Option<ParsedSuccess>, String> {
        take_success(payload.as_object().unwrap())
    }

    #[test]
    fn the_full_form_parses_without_adjustment() {
        let parsed = take(json!({"success": [{
            "metric": "harness.write-refused-behind-batch", "comparison": "<=", "threshold": 0,
            "within": "14d", "starts": "live", "min_n": 3, "confidence": 0.8
        }]}))
        .unwrap()
        .unwrap();
        assert!(parsed.adjusted.is_empty(), "{:?}", parsed.adjusted);
        assert_eq!(
            parsed.value,
            vec![CriterionEdit::Upsert(CriterionInput {
                metric: "harness.write-refused-behind-batch".into(),
                comparison: Some(AlertOp::Le),
                threshold: Some(0.0),
                within_seconds: Some(14 * 86_400),
                starts: Some(Starts::Live),
                min_n: Some(Some(3)),
                confidence: Some(Some(0.8)),
            })]
        );
        assert_eq!(take(json!({"title": "t"})).unwrap(), None);
    }

    #[test]
    fn one_meaning_spellings_are_adjusted_and_conflicts_refused() {
        for key in SUCCESS_ALIASES {
            let parsed =
                take(json!({*key: {"metric": "m", "op": "<", "threshold": 1, "within": "1d"}}))
                    .unwrap()
                    .unwrap();
            assert_eq!(
                parsed.adjusted,
                vec![
                    format!("{key} → success"),
                    "success {…} → [{…}]".to_string(),
                    "success[0].op → success[0].comparison".to_string(),
                ]
            );
            let CriterionEdit::Upsert(input) = &parsed.value[0] else {
                panic!()
            };
            assert_eq!(input.comparison, Some(AlertOp::Lt));
        }
        let both = take(json!({"success": [], "criteria": []})).unwrap_err();
        assert!(both.contains("both"), "{both}");
        let op_and_comparison =
            take(json!({"success": [{"metric": "m", "op": "<", "comparison": ">"}]})).unwrap_err();
        assert!(op_and_comparison.contains("both"), "{op_and_comparison}");
    }

    #[test]
    fn a_withdrawal_names_its_metric_alone() {
        let parsed = parse_success(&json!([{"metric": "m", "withdraw": true}])).unwrap();
        assert_eq!(
            parsed.value,
            vec![CriterionEdit::Withdraw { metric: "m".into() }]
        );
        assert!(
            parse_success(&json!([{"metric": "m", "withdraw": true, "threshold": 1}])).is_err()
        );
    }

    #[test]
    fn criteria_that_cannot_be_judged_are_refused() {
        for (value, why) in [
            (json!([]), "at least one"),
            (json!(false), "a list of criteria"),
            (json!([{"comparison": "<"}]), "needs metric"),
            (json!([{"metric": "Bad Name"}]), "not a metric name"),
            (json!([{"metric": "m", "comparison": "!="}]), "not one of"),
            (json!([{"metric": "m", "threshold": "0"}]), "finite number"),
            (
                json!([{"metric": "m", "within": "30m"}]),
                "an hour at least",
            ),
            (json!([{"metric": "m", "within": "181d"}]), "180 days"),
            (json!([{"metric": "m", "within": "soon"}]), "not a duration"),
            (
                json!([{"metric": "m", "starts": "deploy"}]),
                "live, merge, revision",
            ),
            (json!([{"metric": "m", "min_n": 0}]), "at least 1"),
            (json!([{"metric": "m", "confidence": 1.5}]), "0 to 1"),
            (
                json!([{"metric": "m", "aggregate": "sum"}]),
                "does not take",
            ),
            (json!([{"metric": "m"}, {"metric": "m"}]), "again"),
        ] {
            let error = parse_success(&value).unwrap_err();
            assert!(error.contains(why), "{value}: {error}");
        }
    }
}
