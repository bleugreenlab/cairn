mod firing;
mod schema;
mod store;
mod validation;

pub use firing::*;
pub use schema::*;
pub use store::*;
pub use validation::*;

use crate::wakes::rebuild::{STAMPED_BOOT_SOURCE, UNSTAMPED_BUILD_CAUSE};
use cairn_common::protocol::CallbackRequest;
use cairn_common::query::QueryParam;
use cairn_db::storage::DbError;
use cairn_uri::CairnResource;

pub const MAX_MEASURE_DELAY_SECS: i64 = 180 * 24 * 60 * 60;

pub const APP_DB_SOURCE: &str = "cairn://db";

const SOURCE_EXPECTED: &str = "measure source must be cairn://db (the application database), \
     cairn:@/search (this project's search corpus) or cairn://search (every project's)";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeMeasure {
    pub id: String,
    pub home_id: String,
    pub due_at: i64,
    pub source: String,
    pub sql: String,
    pub reason: String,
    pub issue_uri: Option<String>,
    pub state: String,
    pub outcome: Option<String>,
    pub fired_at: Option<i64>,
    pub created_by: String,
    pub created_at: i64,
    pub validation: MeasureValidation,
    pub validation_error: Option<String>,
    pub live_target: Option<String>,
    pub live_project: Option<String>,
    pub live_delay_secs: Option<i64>,
    pub live_at: Option<i64>,
    pub live_cancel_reason: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MeasureValidation {
    Validated,
    Pending,
    Failed,
}

impl MeasureValidation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Validated => "validated",
            Self::Pending => "pending",
            Self::Failed => "failed",
        }
    }

    fn parse(raw: &str) -> Result<Self, DbError> {
        match raw {
            "validated" => Ok(Self::Validated),
            "pending" => Ok(Self::Pending),
            "failed" => Ok(Self::Failed),
            other => Err(DbError::Internal(format!(
                "unknown wake measure validation '{other}'"
            ))),
        }
    }
}

impl WakeMeasure {
    pub fn read_uri(&self) -> String {
        measure_read_uri(&self.source, &self.sql)
    }
}

pub fn measure_read_uri(source: &str, sql: &str) -> String {
    format!(
        "{source}?{}",
        cairn_common::query::encode_query_params(&[QueryParam {
            key: "sql".to_string(),
            value: sql.to_string(),
        }])
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeasureSpec {
    pub due_at: i64,
    pub source: String,
    pub sql: String,
    pub reason: String,
    pub issue_uri: Option<String>,
    pub validation: MeasureValidation,
}

pub fn parse_due(at: Option<&str>, after: Option<&str>, now: i64) -> Result<i64, String> {
    let due = match (at, after) {
        (Some(_), Some(_)) => return Err("give the measure at or in, not both".to_string()),
        (None, None) => {
            return Err(
                "payload.measure needs at (RFC 3339, e.g. 2026-12-18T17:00:00-08:00) or in \
                 (e.g. \"14d\")"
                    .to_string(),
            )
        }
        (Some(at), None) => chrono::DateTime::parse_from_rfc3339(at.trim())
            .map_err(|error| {
                format!(
                    "invalid measure at \"{at}\": {error}; write RFC 3339 with an offset, e.g. \
                     2026-12-18T17:00:00-08:00"
                )
            })?
            .timestamp(),
        (None, Some(after)) => {
            let ms = cairn_common::duration::parse_duration_ms(after.trim())
                .map_err(|error| format!("invalid measure in \"{after}\": {error}"))?;
            if ms == 0 {
                return Err("measure in must be longer than zero".to_string());
            }
            let secs = i64::try_from(ms.div_ceil(1_000))
                .map_err(|_| "measure in is too large".to_string())?;
            now.saturating_add(secs)
        }
    };
    if due <= now {
        return Err(format!(
            "measure at {} is not in the future",
            cairn_platform::clock::stamp(due).unwrap_or_else(|| due.to_string())
        ));
    }
    if due - now > MAX_MEASURE_DELAY_SECS {
        return Err("a measurement may be filed at most 180 days ahead".to_string());
    }
    Ok(due)
}

pub fn canonical_source(raw: &str, project: &str) -> Result<String, String> {
    let raw = raw.trim();
    let resource = match raw.strip_prefix("cairn:@/") {
        Some("search") => CairnResource::ProjectSearch {
            project: project.to_string(),
        },
        Some(_) => return Err(format!("{SOURCE_EXPECTED} (got \"{raw}\")")),
        None => cairn_uri::classify_uri(raw)
            .map_err(|_| format!("{SOURCE_EXPECTED} (got \"{raw}\")"))?,
    };
    match resource {
        CairnResource::Db => Ok(APP_DB_SOURCE.to_string()),
        CairnResource::ProjectSearch { .. } | CairnResource::WorkspaceSearch => {
            Ok(resource.to_uri())
        }
        _ => Err(format!("{SOURCE_EXPECTED} (got \"{raw}\")")),
    }
}

pub fn issue_label(issue_uri: &str) -> String {
    match cairn_uri::classify_uri(issue_uri) {
        Ok(CairnResource::Issue { project, number }) => {
            format!("{}/{number}", cairn_uri::canonical_project(&project))
        }
        _ => issue_uri.to_string(),
    }
}

pub fn describe_measure_state(measure: &WakeMeasure) -> String {
    if measure.state != "pending" {
        if measure.outcome.as_deref() == Some("closed") {
            if let Some(reason) = measure
                .live_cancel_reason
                .as_ref()
                .or(measure.validation_error.as_ref())
            {
                return format!("cancelled: {reason}");
            }
        }
        return measure.state.clone();
    }
    let issue = measure
        .issue_uri
        .as_deref()
        .map(issue_label)
        .unwrap_or_else(|| "its issue".to_string());
    match measure.validation {
        MeasureValidation::Validated => measure.state.clone(),
        MeasureValidation::Pending => {
            format!("pending, unvalidated until a build contains {issue}")
        }
        MeasureValidation::Failed => format!(
            "pending, does not prepare on a build containing {issue}: {}",
            measure
                .validation_error
                .as_deref()
                .unwrap_or("unknown error")
        ),
    }
}

pub fn thread_read_request(run_id: &str) -> CallbackRequest {
    let mut payload = serde_json::json!({});
    cairn_common::protocol::stamp_callback_origin(
        &mut payload,
        cairn_common::protocol::MODEL_FACING_ORIGIN,
    );
    CallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: Some(run_id.to_string()),
        tool: "read".to_string(),
        payload,
        tool_use_id: None,
        origin: Some(cairn_common::protocol::DispatchOrigin::VerifiedRunLineage),
    }
}

#[doc(hidden)]
pub struct MeasureResult {
    pub failed: bool,
    pub text: String,
}

#[doc(hidden)]
pub fn render_report(
    measure: &WakeMeasure,
    result: &MeasureResult,
    build_unstamped: bool,
) -> String {
    let stamp = |at: i64| cairn_platform::clock::stamp(at).unwrap_or_else(|| at.to_string());
    let mut out = format!(
        "Scheduled measurement: {}\n\nFiled {} for {}",
        measure.reason,
        stamp(measure.created_at),
        stamp(measure.due_at)
    );
    if let Some(issue) = measure.issue_uri.as_deref() {
        out.push_str(&format!(", judging {issue}"));
    }
    out.push_str(&format!(
        ".\n\nQuery on {}:\n```sql\n{}\n```\n\n",
        measure.source, measure.sql
    ));
    if result.failed && measure.validation == MeasureValidation::Pending {
        let issue = measure
            .issue_uri
            .as_deref()
            .map(issue_label)
            .unwrap_or_else(|| "its issue".to_string());
        out.push_str(&if build_unstamped {
            format!(
                "{UNSTAMPED_BUILD_CAUSE}, so this query ran without being validated against a build that contains {issue}. A stamped boot comes from {STAMPED_BOOT_SOURCE}.\n\n"
            )
        } else {
            format!(
                "Its validation was still pending: no stamped build containing {issue} booted before the due time, so the query ran on a build that may lack the schema it names.\n\n"
            )
        });
    }
    out.push_str(if result.failed {
        "The query failed:\n"
    } else {
        "Result:\n"
    });
    out.push_str(&format!("```\n{}\n```\n\n", result.text));
    out.push_str(&format!("Re-run: read `{}`", measure.read_uri()));
    out
}
