//! Antigravity (`agy`) live subscription quota windows, read from the
//! unmodified CLI's own `agy usage --output-format stream-json` output.
//!
//! Tenet 1472: Cairn never reads agy's credentials or calls Google's endpoints.
//! Quota comes only from what `agy` itself prints.

use cairn_llm_wire::agy_acp::{
    classify_refusal, parse_usage_event, ProviderRefusal, QuotaBucket, ResultStatus,
    UsageStreamEvent,
};
use cairn_models_types::usage::{ProviderUsageScope, ProviderUsageWindow};

/// Snapshot source tag for an Antigravity CLI usage probe.
pub const AGY_USAGE_SOURCE: &str = "agy_usage";

/// Arguments for checking Antigravity quota without opening a conversation
/// (`agy` 1.5.22+).
pub const AGY_USAGE_ARGS: &[&str] = &["usage", "--output-format", "stream-json"];

/// Why an `agy usage` probe could not report Gemini quota windows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgyUsageError {
    /// The private agy home is signed out; the operator signs in via `agy`.
    AuthenticationRequired(String),
    /// Any other CLI, protocol, or empty-window failure.
    Failed(String),
}

impl std::fmt::Display for AgyUsageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AuthenticationRequired(message) | Self::Failed(message) => f.write_str(message),
        }
    }
}

/// Parse `agy usage --output-format stream-json` output into Cairn's
/// percentage-based usage windows for the Gemini models group.
///
/// Pure so every shape (normal, exhausted, signed out, non-Gemini buckets) is
/// testable without spawning `agy`.
pub fn parse_agy_usage_stream(
    stdout: &str,
    stderr: &str,
    exit_code: Option<i32>,
) -> Result<Vec<ProviderUsageWindow>, AgyUsageError> {
    let mut buckets: Option<Vec<QuotaBucket>> = None;
    let mut result_error: Option<String> = None;

    for line in stdout.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(event) = parse_usage_event(trimmed) else {
            continue;
        };
        match event {
            UsageStreamEvent::CommandResult(command) if command.name == "usage" => {
                buckets = Some(command.quota_buckets());
            }
            UsageStreamEvent::Result(result) if result.status == ResultStatus::Error => {
                if let Some(error) = result.error {
                    result_error = Some(error);
                }
            }
            _ => {}
        }
    }

    if let Some(buckets) = buckets {
        let mut windows: Vec<ProviderUsageWindow> = buckets
            .into_iter()
            .filter(is_gemini_bucket)
            .filter_map(map_bucket)
            .collect();
        if !windows.is_empty() {
            windows.sort_by_key(window_order);
            return Ok(windows);
        }
    }

    let refusal =
        classify_refusal(stderr).or_else(|| result_error.as_deref().and_then(classify_refusal));
    if matches!(refusal, Some(ProviderRefusal::AuthenticationRequired)) {
        return Err(AgyUsageError::AuthenticationRequired(
            "Antigravity is not signed in. Sign in by running `agy`.".to_string(),
        ));
    }

    let detail = result_error
        .or_else(|| {
            stderr
                .lines()
                .map(str::trim)
                .rfind(|line| !line.is_empty())
                .map(str::to_string)
        })
        .unwrap_or_else(|| match exit_code {
            Some(code) if code != 0 => format!("agy usage exited with status {code}"),
            _ => "agy usage reported no Gemini quota windows".to_string(),
        });
    Err(AgyUsageError::Failed(detail))
}

fn is_gemini_bucket(bucket: &QuotaBucket) -> bool {
    bucket.id.starts_with("gemini-") || bucket.group.eq_ignore_ascii_case("Gemini Models")
}

fn map_bucket(bucket: QuotaBucket) -> Option<ProviderUsageWindow> {
    let remaining_fraction = bucket.remaining_fraction?;
    let remaining_percent = (remaining_fraction * 100.0).clamp(0.0, 100.0);
    let used_percent = (100.0 - remaining_percent).clamp(0.0, 100.0);

    let (label, scope, duration_mins) = match bucket.window.as_deref() {
        Some("5h") => ("5-hour", ProviderUsageScope::RollingWindow, Some(5 * 60)),
        Some("weekly") => ("Week", ProviderUsageScope::Weekly, Some(7 * 24 * 60)),
        _ if bucket.id.ends_with("-5h") => {
            ("5-hour", ProviderUsageScope::RollingWindow, Some(5 * 60))
        }
        _ if bucket.id.ends_with("-weekly") => {
            ("Week", ProviderUsageScope::Weekly, Some(7 * 24 * 60))
        }
        _ => (
            if bucket.name.is_empty() {
                bucket.id.as_str()
            } else {
                bucket.name.as_str()
            },
            ProviderUsageScope::Custom,
            None,
        ),
    };

    let label = label.to_string();
    let resets_at = bucket
        .reset_time
        .as_deref()
        .and_then(|text| chrono::DateTime::parse_from_rfc3339(text).ok())
        .map(|parsed| parsed.timestamp());

    Some(ProviderUsageWindow {
        id: bucket.id,
        label,
        scope,
        scope_target: None,
        used_percent,
        remaining_percent,
        resets_at,
        reset_at_text: match resets_at {
            Some(_) => None,
            None => bucket.reset_time,
        },
        window_duration_mins: duration_mins,
    })
}

fn window_order(window: &ProviderUsageWindow) -> u8 {
    match window.scope {
        ProviderUsageScope::RollingWindow | ProviderUsageScope::Session => 0,
        ProviderUsageScope::Weekly => 1,
        ProviderUsageScope::Custom => 2,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CAPTURED_USAGE_STREAM: &str = concat!(
        r#"{"event":"command_result","command":{"name":"usage","data":{"groups":["#,
        r#"{"name":"Gemini Models","buckets":["#,
        r#"{"id":"gemini-weekly","name":"Weekly Limit Remaining","window":"weekly","remaining_fraction":0.855,"reset_time":"2026-12-08T19:53:36Z"},"#,
        r#"{"id":"gemini-5h","name":"Five Hour Limit Remaining","window":"5h","remaining_fraction":0.974,"reset_time":"2026-12-03T22:59:10Z"}"#,
        r#"]},"#,
        r#"{"name":"Claude and GPT models","buckets":["#,
        r#"{"id":"3p-weekly","name":"Weekly Limit Remaining","window":"weekly","remaining_fraction":1,"reset_time":"1970-01-01T00:00:00Z"}"#,
        r#"]}]}}}"#,
        "\n",
        r#"{"event":"result","result":{"conversation_id":"","status":"SUCCESS","response":"","duration_seconds":0,"num_turns":0}}"#,
        "\n"
    );

    #[test]
    fn parses_gemini_5h_and_weekly_windows_and_ignores_third_party_buckets() {
        let windows = parse_agy_usage_stream(CAPTURED_USAGE_STREAM, "", Some(0)).unwrap();
        assert_eq!(windows.len(), 2);

        assert_eq!(windows[0].id, "gemini-5h");
        assert_eq!(windows[0].label, "5-hour");
        assert_eq!(windows[0].scope, ProviderUsageScope::RollingWindow);
        assert_eq!(windows[0].window_duration_mins, Some(300));
        assert!((windows[0].remaining_percent - 97.4).abs() < 1e-6);
        assert!((windows[0].used_percent - 2.6).abs() < 1e-6);
        assert_eq!(windows[0].resets_at, Some(1_796_338_750));

        assert_eq!(windows[1].id, "gemini-weekly");
        assert_eq!(windows[1].label, "Week");
        assert_eq!(windows[1].scope, ProviderUsageScope::Weekly);
        assert_eq!(windows[1].window_duration_mins, Some(10_080));
        assert!((windows[1].remaining_percent - 85.5).abs() < 1e-6);
        assert!((windows[1].used_percent - 14.5).abs() < 1e-6);
        assert_eq!(windows[1].resets_at, Some(1_796_759_616));
    }

    #[test]
    fn signed_out_usage_probe_is_classified_as_authentication_required() {
        let stdout = r#"{"event":"result","result":{"conversation_id":"","status":"ERROR","error":"authentication failed or timed out"}}"#;
        let stderr = "Error: authentication required. Run 'agy' to log in, then retry.\n";
        let err = parse_agy_usage_stream(stdout, stderr, Some(1)).unwrap_err();
        assert!(matches!(err, AgyUsageError::AuthenticationRequired(_)));
    }
}
