use std::ops::Deref;
use std::time::Instant;

use serde::{Deserialize, Serialize};

pub const TARGET_ID: &str = "issue_billable_primary_maker.v1";

pub const TARGET_DEFINITION: &str = "billable tokens (input + cache_create + cache_read + output, thinking excluded) of the issue's realised primary maker, over every execution and sub-agent job, through resolution";

#[cfg(any(test, feature = "test-utils"))]
pub const VALID_OUTCOMES_FIXTURE: &str = include_str!("fixtures/forecast_outcomes.json");

pub const ANSWERER_KIND_DECIDE_SCORE: &str = "decide_score";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssueRef {
    pub id: String,
    pub uri: String,
}

#[derive(Debug, Clone)]
pub struct ForecastRequest {
    pub issue: IssueRef,
    pub title: String,
    pub description: String,
    pub text_hash: String,
    pub filing_maker: Option<String>,
    pub filing_model: Option<String>,
    pub recipe: Option<String>,
    pub first_step_role: Option<String>,
    pub first_step_addons: Vec<String>,
    pub snapshot_at: i64,
    pub deadline: Instant,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ForecastOutcome {
    Available(Box<Forecast>),
    Unavailable(Unavailable),
    NotApplicable(NotApplicable),
}

impl ForecastOutcome {
    pub fn unavailable(reason: UnavailableReason, detail: impl Into<String>) -> Self {
        Self::Unavailable(Unavailable::new(reason, detail))
    }

    pub fn not_applicable(reason: NotApplicableReason, detail: impl Into<String>) -> Self {
        Self::NotApplicable(NotApplicable {
            reason,
            detail: detail.into(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetDef {
    pub id: String,
    pub definition: String,
}

impl TargetDef {
    pub fn current() -> Self {
        Self {
            id: TARGET_ID.to_string(),
            definition: TARGET_DEFINITION.to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AnswererProvenance {
    pub kind: String,
    pub version: String,
    pub model: String,
    pub provider: String,
    pub question_version: String,
    pub measured_by: String,
    pub zdr_satisfied_by: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    pub latency_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CalibrationProvenance {
    pub version: String,
    pub as_of: i64,
    pub table_window: [i64; 2],
    pub shift_window: [i64; 2],
    pub fit_n: u64,
    pub shift_n: u64,
    pub group: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SoftBasis {
    TopScoreBin,
    #[serde(rename = "bin_heldout_coverage_below_0_85")]
    BinHeldoutCoverageBelow085,
    #[serde(rename = "largest_actuals_heldout_coverage_below_0_85")]
    LargestActualsHeldoutCoverageBelow085,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplicabilityFlags {
    pub p90_soft: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p90_soft_basis: Option<SoftBasis>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ForecastFields {
    pub p50_tokens: u64,
    pub p90_tokens: u64,
    pub target: TargetDef,
    pub answerer: AnswererProvenance,
    pub calibration: CalibrationProvenance,
    pub flags: ApplicabilityFlags,
    pub input_hash: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "ForecastFields", into = "ForecastFields")]
pub struct Forecast(ForecastFields);

#[derive(Debug, Clone, PartialEq)]
pub struct ForecastParts {
    pub answerer: AnswererProvenance,
    pub calibration: CalibrationProvenance,
    pub flags: ApplicabilityFlags,
    pub input_hash: String,
}

impl Forecast {
    pub fn from_ln(p50_ln: f64, p90_ln: f64, parts: ForecastParts) -> Result<Self, String> {
        let tokens = |name: &str, ln: f64| -> Result<u64, String> {
            let value = ln.exp().round();
            if !value.is_finite() || value < 0.0 || value >= u64::MAX as f64 {
                return Err(format!("{name} of ln {ln} is not a finite token count"));
            }
            Ok(value as u64)
        };
        Self::try_from(ForecastFields {
            p50_tokens: tokens("p50", p50_ln)?,
            p90_tokens: tokens("p90", p90_ln)?,
            target: TargetDef::current(),
            answerer: parts.answerer,
            calibration: parts.calibration,
            flags: parts.flags,
            input_hash: parts.input_hash,
        })
    }
}

impl TryFrom<ForecastFields> for Forecast {
    type Error = String;

    fn try_from(fields: ForecastFields) -> Result<Self, String> {
        if fields.p90_tokens < fields.p50_tokens {
            return Err(format!(
                "p90 ({}) is below p50 ({})",
                fields.p90_tokens, fields.p50_tokens
            ));
        }
        if fields.target.id != TARGET_ID {
            return Err(format!("target {} is not {TARGET_ID}", fields.target.id));
        }
        if fields.flags.p90_soft != fields.flags.p90_soft_basis.is_some() {
            return Err("p90_soft and its basis disagree".to_string());
        }
        Ok(Self(fields))
    }
}

impl From<Forecast> for ForecastFields {
    fn from(forecast: Forecast) -> Self {
        forecast.0
    }
}

impl Deref for Forecast {
    type Target = ForecastFields;

    fn deref(&self) -> &ForecastFields {
        &self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnavailableReason {
    NoActiveCalibration,
    DeadlineExceeded,
    AnswererFailed,
    AnswererUnanswerable,
    Refused,
    ScrubUnavailable,
}

impl UnavailableReason {
    pub fn retryable(self) -> bool {
        matches!(
            self,
            Self::NoActiveCalibration | Self::DeadlineExceeded | Self::AnswererFailed
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unavailable {
    pub reason: UnavailableReason,
    pub retryable: bool,
    pub detail: String,
}

impl Unavailable {
    pub fn new(reason: UnavailableReason, detail: impl Into<String>) -> Self {
        Self {
            reason,
            retryable: reason.retryable(),
            detail: detail.into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotApplicableReason {
    MakerNotAnthropic,
    MakerUnknown,
    CoordinatorRole,
    EmptyText,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotApplicable {
    pub reason: NotApplicableReason,
    pub detail: String,
}
