use crate::subscriptions::{PlanCount, UnpricedAccount};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default)]
pub struct Scope {
    pub(crate) project_id: Option<String>,
}

impl Scope {
    pub fn new(project_id: Option<String>) -> Self {
        Self { project_id }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct TimeRange {
    pub(crate) start: Option<i64>,
    pub(crate) end: Option<i64>,
}

impl TimeRange {
    pub fn new(start: Option<i64>, end: Option<i64>) -> Self {
        Self { start, end }
    }

    pub fn start(&self) -> Option<i64> {
        self.start
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bucket {
    Hour,
    Day,
    Week,
    Month,
}

impl Bucket {
    pub(crate) fn bucket_expr(self, ts_col: &str) -> String {
        match self {
            Bucket::Hour => format!("({ts_col} / 3600) * 3600"),
            Bucket::Day => format!("({ts_col} / 86400) * 86400"),
            Bucket::Week => format!("({ts_col} / 604800) * 604800"),
            Bucket::Month => {
                format!("CAST(strftime('%s', {ts_col}, 'unixepoch', 'start of month') AS INTEGER)")
            }
        }
    }

    pub fn parse(raw: Option<&str>) -> Self {
        match raw {
            Some(s) if s.eq_ignore_ascii_case("hour") => Bucket::Hour,
            Some(s) if s.eq_ignore_ascii_case("week") => Bucket::Week,
            Some(s) if s.eq_ignore_ascii_case("month") => Bucket::Month,
            _ => Bucket::Day,
        }
    }
}

// WHY: These windows must match the Analytics page so both surfaces price the same groups.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Window {
    H24,
    D7,
    D30,
    D90,
    All,
}

impl Window {
    pub const ALL: [Window; 5] = [
        Window::H24,
        Window::D7,
        Window::D30,
        Window::D90,
        Window::All,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Window::H24 => "24h",
            Window::D7 => "7d",
            Window::D30 => "30d",
            Window::D90 => "90d",
            Window::All => "all",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|w| w.as_str().eq_ignore_ascii_case(raw))
    }

    fn days(self) -> Option<i64> {
        match self {
            Window::H24 => Some(1),
            Window::D7 => Some(7),
            Window::D30 => Some(30),
            Window::D90 => Some(90),
            Window::All => None,
        }
    }

    pub fn bucket(self) -> Bucket {
        match self {
            Window::H24 => Bucket::Hour,
            Window::D7 | Window::D30 => Bucket::Day,
            Window::D90 | Window::All => Bucket::Week,
        }
    }

    pub fn scope_at(self, now: i64) -> (TimeRange, Bucket) {
        let bucket = self.bucket();
        let grain = if bucket == Bucket::Hour { 3600 } else { 86_400 };
        let start = self
            .days()
            .map(|days| (now - days * 86_400).div_euclid(grain) * grain);
        (TimeRange::new(start, None), bucket)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SpendNodeKind {
    Thread,
    Issue,
    Own,
    Unparented,
    Other,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ModelSpend {
    pub model: String,
    pub cost_usd: f64,
    pub billable_tokens: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SpendNode {
    pub id: String,
    pub kind: SpendNodeKind,
    pub label: String,
    pub project_key: Option<String>,
    pub number: Option<i64>,
    pub title: Option<String>,
    pub cost_usd: f64,
    pub billable_tokens: i64,
    pub models: Vec<ModelSpend>,
    pub children: Vec<SpendNode>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct SpendByThread {
    pub total_cost_usd: f64,
    pub billable_tokens: i64,
    pub roots: Vec<SpendNode>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TokensPerSessionPoint {
    pub(crate) bucket_start: i64,
    pub(crate) avg_tokens: f64,
    pub(crate) session_count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TokensPerLocPoint {
    pub(crate) job_id: String,
    pub(crate) ts: i64,
    pub(crate) billable_tokens: i64,
    pub(crate) lines_changed: i64,
    pub(crate) tokens_per_line: f64,
    pub(crate) cost_usd: f64,
    pub(crate) model: Option<String>,
    pub(crate) role: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct BackendCostPoint {
    pub(crate) bucket_start: i64,
    pub(crate) backend: String,
    pub(crate) cost_usd: f64,
    pub(crate) billable_tokens: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ModelTokenPoint {
    pub(crate) bucket_start: i64,
    pub(crate) model: String,
    pub(crate) billable_tokens: i64,
    pub(crate) input_tokens: i64,
    pub(crate) output_tokens: i64,
    pub(crate) cost_usd: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TokenCompositionPoint {
    pub(crate) bucket_start: i64,
    pub(crate) input: i64,
    pub(crate) cache_read: i64,
    pub(crate) cache_create: i64,
    pub(crate) output: i64,
    pub(crate) thinking: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProjectCost {
    pub(crate) project_id: String,
    pub(crate) project_name: String,
    pub(crate) cost_usd: f64,
    pub(crate) billable_tokens: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ToolErrorRatePoint {
    pub(crate) bucket_start: i64,
    pub(crate) total: i64,
    pub(crate) errors: i64,
    pub(crate) error_rate: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct HeatmapCell {
    pub(crate) day_of_week: i64,
    pub(crate) hour: i64,
    pub(crate) tokens: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct CostPoint {
    pub(crate) bucket_start: i64,
    pub(crate) cost_usd: f64,
    pub(crate) billable_tokens: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveCostPoint {
    pub(crate) month_start: i64,
    pub(crate) bucket_start: i64,
    pub(crate) backend: String,
    pub(crate) metered: bool,
    pub(crate) provisional: bool,
    pub(crate) subscription_cost: Option<f64>,
    pub(crate) plans: Vec<PlanCount>,
    pub(crate) unpriced_accounts: Vec<UnpricedAccount>,
    pub(crate) list_cost: f64,
    pub(crate) scoped_cost: f64,
    pub(crate) ratio: Option<f64>,
    pub(crate) effective_cost: f64,
    pub(crate) billable_tokens: i64,
    pub(crate) input_tokens: i64,
    pub(crate) output_tokens: i64,
    pub(crate) effective_input_cost: f64,
    pub(crate) effective_output_cost: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct EconomicsRow {
    pub(crate) key: String,
    pub(crate) billable_tokens: i64,
    pub(crate) cost_usd: f64,
    pub(crate) runs: i64,
    pub(crate) input_tokens: i64,
    pub(crate) cache_read_tokens: i64,
    pub(crate) cache_create_tokens: i64,
    pub(crate) output_tokens: i64,
    pub(crate) thinking_tokens: i64,
    pub(crate) cache_hit_ratio: f64,
    pub(crate) thinking_share: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct ModelRoleEconomics {
    pub(crate) by_model: Vec<EconomicsRow>,
    pub(crate) by_role: Vec<EconomicsRow>,
    pub(crate) price_source_date: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct ToolBackfillSummary {
    pub(crate) runs_processed: i64,
    pub(crate) rows_written: i64,
    pub(crate) total_indexed: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TargetShapeRow {
    pub(crate) verb: String,
    pub(crate) scheme: String,
    pub(crate) kind: String,
    pub(crate) count: i64,
    pub(crate) error_count: i64,
    pub(crate) error_rate: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TopTargetRow {
    pub(crate) target: String,
    pub(crate) scheme: String,
    pub(crate) count: i64,
    pub(crate) error_count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ToolCallsPerSessionPoint {
    pub(crate) bucket_start: i64,
    pub(crate) avg_calls: f64,
    pub(crate) session_count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ToolMixPoint {
    pub(crate) bucket_start: i64,
    pub(crate) verb: String,
    pub(crate) count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TimeCompositionPoint {
    pub(crate) bucket_start: i64,
    pub(crate) active_s: i64,
    pub(crate) tool_s: i64,
    pub(crate) model_overhead_s: i64,
    pub(crate) run_count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ToolTimeMixPoint {
    pub(crate) bucket_start: i64,
    pub(crate) verb: String,
    pub(crate) seconds: i64,
    pub(crate) count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct CommandDurationRow {
    pub(crate) verb: String,
    pub(crate) scheme: String,
    pub(crate) kind: String,
    pub(crate) target: Option<String>,
    pub(crate) count: i64,
    pub(crate) total_s: i64,
    pub(crate) avg_s: f64,
    pub(crate) max_s: i64,
    pub(crate) error_count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SessionDurationPoint {
    pub(crate) bucket_start: i64,
    pub(crate) session_count: i64,
    pub(crate) avg_s: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TargetBreakdown {
    pub(crate) shapes: Vec<TargetShapeRow>,
    pub(crate) top_targets: Vec<TopTargetRow>,
    pub(crate) total: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PrEconomicsRow {
    pub(crate) key: String,
    pub(crate) pr_count: i64,
    pub(crate) cost_usd: f64,
    pub(crate) billable_tokens: i64,
    pub(crate) lines_changed: i64,
    pub(crate) cost_per_pr: f64,
    pub(crate) tokens_per_pr: f64,
    pub(crate) tokens_per_line: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct MergedPrEconomics {
    pub(crate) by_model: Vec<PrEconomicsRow>,
    pub(crate) by_role: Vec<PrEconomicsRow>,
    pub(crate) price_source_date: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PrCostTrendPoint {
    pub(crate) bucket_start: i64,
    pub(crate) pr_count: i64,
    pub(crate) cost_usd: f64,
    pub(crate) billable_tokens: i64,
    pub(crate) lines_changed: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct IssueLeadTimePoint {
    pub(crate) lead_seconds: i64,
    pub(crate) merged_at: i64,
}
