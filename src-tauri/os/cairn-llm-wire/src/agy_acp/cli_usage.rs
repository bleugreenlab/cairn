use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq)]
pub enum UsageStreamEvent {
    CommandResult(CommandResult),
    Result(UsageResult),
    Other { event: String, raw: Value },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResultStatus {
    #[serde(rename = "SUCCESS")]
    Success,
    #[serde(rename = "ERROR")]
    Error,
    #[serde(untagged)]
    Other(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct UsageResult {
    pub status: ResultStatus,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct CommandResult {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub data: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QuotaBucket {
    pub group: String,
    pub id: String,
    pub name: String,
    pub window: Option<String>,
    pub remaining_fraction: Option<f64>,
    pub reset_time: Option<String>,
}

impl CommandResult {
    pub fn quota_buckets(&self) -> Vec<QuotaBucket> {
        if self.name != "usage" {
            return Vec::new();
        }
        let text =
            |value: &Value, key: &str| value.get(key).and_then(Value::as_str).map(str::to_string);
        let groups = self.data.get("groups").and_then(Value::as_array);
        groups
            .into_iter()
            .flatten()
            .flat_map(|group| {
                let group_name = text(group, "name").unwrap_or_default();
                let buckets = group.get("buckets").and_then(Value::as_array);
                buckets
                    .into_iter()
                    .flatten()
                    .map(move |bucket| QuotaBucket {
                        group: group_name.clone(),
                        id: text(bucket, "id").unwrap_or_default(),
                        name: text(bucket, "name").unwrap_or_default(),
                        window: text(bucket, "window"),
                        remaining_fraction: bucket
                            .get("remaining_fraction")
                            .and_then(Value::as_f64),
                        reset_time: text(bucket, "reset_time")
                            // WHY: agy prints the Unix epoch as `reset_time`
                            // for a window nothing has drawn on.
                            .filter(|time| !time.starts_with("1970-01-01")),
                    })
            })
            .collect()
    }
}

pub fn parse_usage_event(line: &str) -> Result<UsageStreamEvent, String> {
    let raw: Value = serde_json::from_str(line.trim())
        .map_err(|error| format!("agy usage line is not JSON: {error}"))?;
    let event = raw
        .get("event")
        .and_then(Value::as_str)
        .ok_or_else(|| "agy usage line has no `event`".to_string())?
        .to_string();
    let payload = |key: &str| {
        raw.get(key)
            .cloned()
            .ok_or_else(|| format!("agy `{event}` event has no `{key}` payload"))
    };
    let invalid = |error: serde_json::Error| format!("agy `{event}` event is malformed: {error}");
    Ok(match event.as_str() {
        "command_result" => UsageStreamEvent::CommandResult(
            serde_json::from_value(payload("command")?).map_err(invalid)?,
        ),
        "result" => {
            UsageStreamEvent::Result(serde_json::from_value(payload("result")?).map_err(invalid)?)
        }
        _ => UsageStreamEvent::Other { event, raw },
    })
}
