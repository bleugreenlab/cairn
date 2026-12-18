use serde::{Deserialize, Serialize};

pub const MAX_PROGRESS_READ_BYTES: u64 = 4096;
pub const MAX_PHASE_CHARS: usize = 64;
pub const MAX_UNIT_CHARS: usize = 32;
pub const MAX_MESSAGE_CHARS: usize = 512;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProgressFields {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl ProgressFields {
    pub fn determinate(&self) -> Option<(u64, u64)> {
        let total = self.total.filter(|total| *total > 0)?;
        Some((self.current.unwrap_or(0).min(total), total))
    }

    pub fn percent(&self) -> Option<u64> {
        self.determinate()
            .map(|(current, total)| current.saturating_mul(100) / total)
    }

    pub fn describe(&self) -> String {
        let mut parts = Vec::new();
        if let Some(phase) = &self.phase {
            parts.push(phase.clone());
        }
        if let Some((current, total)) = self.determinate() {
            let unit = self
                .unit
                .as_deref()
                .map(|unit| format!(" {unit}"))
                .unwrap_or_default();
            parts.push(format!(
                "{} / {}{unit} ({}%)",
                group_thousands(current),
                group_thousands(total),
                self.percent().unwrap_or(0)
            ));
        } else if let Some(current) = self.current {
            let unit = self
                .unit
                .as_deref()
                .map(|unit| format!(" {unit}"))
                .unwrap_or_default();
            parts.push(format!("{}{unit}", group_thousands(current)));
        }
        if let Some(message) = &self.message {
            parts.push(message.clone());
        }
        parts.join(", ")
    }

    pub fn brief(&self) -> String {
        let head = self
            .phase
            .clone()
            .or_else(|| self.message.clone())
            .unwrap_or_default();
        let head = truncate_chars(&head, 40);
        match self.percent() {
            Some(percent) if head.is_empty() => format!("{percent}%"),
            Some(percent) => format!("{head} {percent}%"),
            None => head,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProgressSnapshot {
    #[serde(flatten)]
    pub fields: ProgressFields,
    pub written_at_unix_ms: u64,
    pub sampled_at_unix_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchItemProgress {
    pub request_id: String,
    pub attempt_id: String,
    pub stream_id: String,
    pub snapshot: ProgressSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProgressView {
    #[serde(flatten)]
    pub snapshot: ProgressSnapshot,
    pub since_sample_ms: u64,
    pub since_write_ms: u64,
}

impl ProgressView {
    // WHY: the write's lead over the sample is a difference of two
    // executor-clock instants, so skew between machines cancels.
    pub fn at(snapshot: ProgressSnapshot, received_at_ms: u64, now_ms: u64) -> Self {
        let since_sample_ms = now_ms.saturating_sub(received_at_ms);
        let since_write_ms = since_sample_ms.saturating_add(
            snapshot
                .sampled_at_unix_ms
                .saturating_sub(snapshot.written_at_unix_ms),
        );
        Self {
            snapshot,
            since_sample_ms,
            since_write_ms,
        }
    }
}

// WHY: nothing a script writes may fail its batch, so `None` (keep the
// previous snapshot) answers an empty file or an unfinished JSON write.
pub fn parse_progress_tail(bytes: &[u8]) -> Option<ProgressFields> {
    let text = String::from_utf8_lossy(bytes);
    let line = text
        .split('\n')
        .map(str::trim)
        .rfind(|line| !line.is_empty())?;
    if line.starts_with('{') {
        let serde_json::Value::Object(object) = serde_json::from_str(line).ok()? else {
            return None;
        };
        let text = |key: &str, cap: usize| {
            object
                .get(key)
                .and_then(serde_json::Value::as_str)
                .and_then(|value| clean(value, cap))
        };
        let count = |key: &str| {
            object
                .get(key)
                .and_then(serde_json::Value::as_f64)
                .filter(|value| value.is_finite() && *value >= 0.0)
                .map(|value| value.floor().min(u64::MAX as f64) as u64)
        };
        return Some(ProgressFields {
            phase: text("phase", MAX_PHASE_CHARS),
            current: count("current"),
            total: count("total"),
            unit: text("unit", MAX_UNIT_CHARS),
            message: text("message", MAX_MESSAGE_CHARS),
        });
    }
    // WHY: A read that began inside a long line can start mid-character.
    let line = line.trim_start_matches(char::REPLACEMENT_CHARACTER);
    Some(ProgressFields {
        message: clean(line, MAX_MESSAGE_CHARS),
        ..ProgressFields::default()
    })
}

fn clean(value: &str, cap: usize) -> Option<String> {
    let value: String = value.chars().filter(|c| !c.is_control()).collect();
    let value = truncate_chars(value.trim(), cap);
    (!value.is_empty()).then_some(value)
}

fn truncate_chars(value: &str, cap: usize) -> String {
    match value.char_indices().nth(cap) {
        Some((end, _)) => value[..end].trim_end().to_string(),
        None => value.to_string(),
    }
}

fn group_thousands(value: u64) -> String {
    let digits = value.to_string();
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Option<ProgressFields> {
        parse_progress_tail(text.as_bytes())
    }

    #[test]
    fn a_plain_line_is_the_message() {
        assert_eq!(
            parse("step 2/5\n"),
            Some(ProgressFields {
                message: Some("step 2/5".into()),
                ..Default::default()
            })
        );
    }

    #[test]
    fn a_json_line_fills_every_field_and_ignores_unknown_keys() {
        let fields = parse(
            r#"{"phase":"prefill","current":14200,"total":22054,"unit":"prefixes","message":"shard 9","eta":3}"#,
        )
        .unwrap();
        assert_eq!(
            fields,
            ProgressFields {
                phase: Some("prefill".into()),
                current: Some(14200),
                total: Some(22054),
                unit: Some("prefixes".into()),
                message: Some("shard 9".into()),
            }
        );
        assert_eq!(
            fields.describe(),
            "prefill, 14,200 / 22,054 prefixes (64%), shard 9"
        );
        assert_eq!(fields.brief(), "prefill 64%");
    }

    #[test]
    fn a_phase_alone_is_indeterminate() {
        let fields = parse(r#"{"phase":"warmup"}"#).unwrap();
        assert_eq!(fields.determinate(), None);
        assert_eq!(fields.describe(), "warmup");
    }

    #[test]
    fn a_zero_total_is_indeterminate_and_current_is_clamped_for_display() {
        assert_eq!(
            parse(r#"{"current":3,"total":0}"#).unwrap().determinate(),
            None
        );
        let over = parse(r#"{"current":12,"total":10}"#).unwrap();
        assert_eq!(over.current, Some(12));
        assert_eq!(over.determinate(), Some((10, 10)));
        assert_eq!(over.percent(), Some(100));
    }

    #[test]
    fn numbers_are_floored_and_negative_ones_dropped() {
        let fields = parse(r#"{"current":2.9,"total":-4}"#).unwrap();
        assert_eq!(fields.current, Some(2));
        assert_eq!(fields.total, None);
    }

    #[test]
    fn the_last_non_empty_line_wins() {
        let fields = parse("one\n{\"phase\":\"two\"}\n\n  \n").unwrap();
        assert_eq!(fields.phase.as_deref(), Some("two"));
    }

    #[test]
    fn a_partial_json_line_or_an_empty_file_keeps_the_previous_snapshot() {
        assert_eq!(parse("{\"phase\":\"a\"}\n{\"phase\":\"pre"), None);
        assert_eq!(parse(""), None);
        assert_eq!(parse("\n \n"), None);
        assert_eq!(parse("{1}"), None);
    }

    #[test]
    fn a_long_line_is_capped_on_a_character_boundary() {
        let line = "é".repeat(3000);
        let bytes = line.as_bytes();
        let tail = &bytes[bytes.len() - MAX_PROGRESS_READ_BYTES as usize + 1..];
        let message = parse_progress_tail(tail).unwrap().message.unwrap();
        assert_eq!(message.chars().count(), MAX_MESSAGE_CHARS);
        assert!(message.chars().all(|c| c == 'é'));
    }

    #[test]
    fn invalid_utf8_and_control_characters_are_cleaned() {
        let fields = parse_progress_tail(b"ok \xff\x07bell\tdone").unwrap();
        assert_eq!(fields.message.as_deref(), Some("ok \u{fffd}belldone"));
        let json = parse(r#"{"phase":"a\u0000b","unit":""}"#).unwrap();
        assert_eq!(json.phase.as_deref(), Some("ab"));
        assert_eq!(json.unit, None);
    }

    #[test]
    fn the_view_measures_both_ages_on_the_runners_clock() {
        let skew = 120_000;
        let snapshot = ProgressSnapshot {
            fields: ProgressFields::default(),
            written_at_unix_ms: 1_000_000 + skew,
            sampled_at_unix_ms: 1_004_000 + skew,
        };
        let view = ProgressView::at(snapshot, 1_005_000, 1_008_000);
        assert_eq!(view.since_sample_ms, 3_000);
        assert_eq!(view.since_write_ms, 7_000);
    }

    #[test]
    fn a_snapshot_serializes_flat_and_camel_case() {
        let snapshot = ProgressSnapshot {
            fields: ProgressFields {
                phase: Some("p".into()),
                ..Default::default()
            },
            written_at_unix_ms: 1,
            sampled_at_unix_ms: 2,
        };
        assert_eq!(
            serde_json::to_value(&snapshot).unwrap(),
            serde_json::json!({"phase":"p","writtenAtUnixMs":1,"sampledAtUnixMs":2})
        );
    }
}
