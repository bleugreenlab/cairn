use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::catalog::Modality;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderUsageScope {
    Session,
    Weekly,
    RollingWindow,
    Custom,
}

pub fn slugify(label: &str) -> String {
    label
        .to_ascii_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect::<String>()
        .split('-')
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("-")
}

pub fn model_scope_matches(scope_target: &str, requested_model: &str) -> bool {
    let target = slugify(scope_target);
    let model = slugify(requested_model);
    if target.is_empty() || model.is_empty() {
        return false;
    }
    model == target
        || model
            .split('-')
            .collect::<Vec<_>>()
            .windows(target.split('-').count())
            .any(|parts| parts.join("-") == target)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderUsageFamily {
    pub key: String,
    pub label: String,
    pub name: String,
    pub scope: ProviderUsageScope,
    pub scope_target: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderUsageErrorKind {
    UsageProbeAuthentication,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AccountHoldKind {
    // WHY: persisted holds without a kind mean exhausted credits, so the serde
    // default stays `Credits`.
    #[default]
    Credits,
    // WHY: Anthropic signals unaccepted Consumer Terms only as an HTTP 400 on
    // every request.
    TermsAcceptance,
    SignInExpired,
    SignedInElsewhere,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AccountHold {
    pub since: i64,
    #[serde(default)]
    pub kind: AccountHoldKind,
    pub detail: String,
}

impl AccountHoldKind {
    pub fn summary(self) -> &'static str {
        match self {
            AccountHoldKind::Credits => "usage credits are exhausted",
            AccountHoldKind::TermsAcceptance => {
                "the account must accept the provider's updated Consumer Terms"
            }
            AccountHoldKind::SignInExpired => "the provider will no longer renew its sign-in",
            AccountHoldKind::SignedInElsewhere => "it is signed in on another machine",
        }
    }

    pub fn operator_action(self, signed_in_as: &str) -> String {
        match self {
            AccountHoldKind::Credits => "Cairn cannot detect a top-up automatically; add credits, then mark the account available in Settings → Providers.".to_string(),
            AccountHoldKind::TermsAcceptance => format!(
                "Accept the updated Consumer Terms at claude.ai signed in as {signed_in_as}, then refresh this provider's usage (or mark the account available in Settings → Providers) to try it again."
            ),
            AccountHoldKind::SignInExpired => format!(
                "Reconnect {signed_in_as} from Settings → Providers."
            ),
            AccountHoldKind::SignedInElsewhere => format!(
                "Sign in as {signed_in_as} on this machine from Settings → Providers."
            ),
        }
    }
}

pub fn agent_account_name<'a>(id: &'a str, label: &'a str) -> &'a str {
    if label.trim().is_empty() || label.contains('@') {
        id
    } else {
        label
    }
}

impl AccountHold {
    pub fn describe(&self, since: &str, signed_in_as: &str) -> String {
        if self.kind == AccountHoldKind::SignedInElsewhere {
            return format!(
                "{}. {}",
                self.kind.summary(),
                self.kind.operator_action(signed_in_as)
            );
        }
        format!(
            "{} since {since} ({}). {}",
            self.kind.summary(),
            self.detail,
            self.kind.operator_action(signed_in_as)
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderUsageWindow {
    pub id: String,
    pub label: String,
    pub scope: ProviderUsageScope,
    pub scope_target: Option<String>,
    pub used_percent: f64,
    pub remaining_percent: f64,
    pub resets_at: Option<i64>,
    pub reset_at_text: Option<String>,
    pub window_duration_mins: Option<i32>,
}

impl ProviderUsageWindow {
    // WHY: the reset-less `claude` window stays live for five minutes after
    // capture, the bound that the terminal-429 quarantine uses.
    pub fn is_live_at(&self, captured_at: i64, now: i64) -> bool {
        match self.resets_at {
            Some(resets_at) => resets_at > now,
            None if self.id == "claude" => captured_at + 5 * 60 > now,
            None => true,
        }
    }

    pub fn matches_model(&self, requested_model: Option<&str>) -> bool {
        self.scope_target.as_deref().is_none_or(|target| {
            requested_model.is_none_or(|model| model_scope_matches(target, model))
        })
    }

    pub fn family_name(&self) -> String {
        match (self.scope, self.scope_target.as_deref()) {
            (ProviderUsageScope::Session, _) => "Session".to_string(),
            (ProviderUsageScope::Weekly, None) => "Week".to_string(),
            (ProviderUsageScope::Weekly, Some(model)) => model.to_string(),
            (ProviderUsageScope::RollingWindow, _) => match self.window_duration_mins {
                Some(mins) if mins > 0 && mins % (24 * 60) == 0 => {
                    format!("{}-day", mins / (24 * 60))
                }
                Some(mins) if mins > 0 && mins % 60 == 0 => format!("{}-hour", mins / 60),
                Some(mins) if mins > 0 => format!("{mins}-minute"),
                _ => self.label.clone(),
            },
            (ProviderUsageScope::Custom, _) => self.label.clone(),
        }
    }

    // WHY: providers name the same allowance differently (Claude `weekly_all`,
    // Codex `secondary`), so the key comes from what the window measures.
    pub fn family(&self) -> ProviderUsageFamily {
        let (key, label) = match (self.scope, self.scope_target.as_deref()) {
            (ProviderUsageScope::Session, _) => {
                ("session".to_string(), "Current session".to_string())
            }
            (ProviderUsageScope::Weekly, None) => (
                "weekly".to_string(),
                "Current week (all models)".to_string(),
            ),
            (ProviderUsageScope::Weekly, Some(model)) => (
                format!("weekly:{}", slugify(model)),
                format!("Current week ({model})"),
            ),
            (ProviderUsageScope::RollingWindow, _) => (
                match self.window_duration_mins {
                    Some(mins) => format!("rolling:{mins}"),
                    None => format!("rolling:{}", slugify(&self.id)),
                },
                self.label.clone(),
            ),
            (ProviderUsageScope::Custom, _) => {
                (format!("custom:{}", slugify(&self.id)), self.label.clone())
            }
        };
        ProviderUsageFamily {
            key,
            label,
            name: self.family_name(),
            scope: self.scope,
            scope_target: self.scope_target.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderCreditsSnapshot {
    pub balance: Option<f64>,
    pub total_granted: Option<f64>,
    pub total_used: Option<f64>,
    pub currency: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderUsageResetCredit {
    pub expires_at: Option<i64>,
    pub expires_at_text: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderUsageResetCredits {
    pub available_count: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub credits: Vec<ProviderUsageResetCredit>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderUsageResetResult {
    pub outcome: String,
    pub snapshot: ProviderUsageSnapshot,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderModelUsageRow {
    pub model: String,
    pub cost_usd: f64,
    pub tokens: Option<i64>,
    pub runs: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderUsageSnapshot {
    pub backend: String,
    pub source: String,
    pub captured_at: i64,
    pub windows: Vec<ProviderUsageWindow>,
    pub credits: Option<ProviderCreditsSnapshot>,
    pub reset_credits: Option<ProviderUsageResetCredits>,
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_kind: Option<ProviderUsageErrorKind>,
    pub unsupported_reason: Option<String>,
    pub raw: Option<Value>,
    // WHY: window snapshots omit the key so persisted Claude and Codex JSON stays
    // the same, and `Some(empty)` is the panel's empty state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_breakdown: Option<Vec<ProviderModelUsageRow>>,
}

impl ProviderUsageSnapshot {
    pub fn unsupported(backend: &str, source: &str, reason: impl Into<String>) -> Self {
        Self {
            backend: backend.to_string(),
            source: source.to_string(),
            captured_at: 0,
            windows: Vec::new(),
            credits: None,
            reset_credits: None,
            error: None,
            error_kind: None,
            unsupported_reason: Some(reason.into()),
            raw: None,
            model_breakdown: None,
        }
    }

    pub fn error_with_kind(
        backend: &str,
        source: &str,
        kind: ProviderUsageErrorKind,
        message: impl Into<String>,
        raw: Option<Value>,
    ) -> Self {
        let mut snapshot = Self::error(backend, source, message, raw);
        snapshot.error_kind = Some(kind);
        snapshot
    }

    pub fn error(
        backend: &str,
        source: &str,
        message: impl Into<String>,
        raw: Option<Value>,
    ) -> Self {
        Self {
            backend: backend.to_string(),
            source: source.to_string(),
            captured_at: 0,
            windows: Vec::new(),
            credits: None,
            reset_credits: None,
            error: Some(message.into()),
            error_kind: None,
            unsupported_reason: None,
            raw,
            model_breakdown: None,
        }
    }

    fn has_measurement(&self) -> bool {
        !self.windows.is_empty() || self.model_breakdown.is_some() || self.credits.is_some()
    }

    // WHY: the store keeps the higher-ranked snapshot, so a coarse live
    // `rate_limit_event` never replaces endpoint windows.
    pub fn panel_rank(&self) -> u8 {
        if !self.has_measurement() && (self.error.is_some() || self.unsupported_reason.is_some()) {
            return 0;
        }
        match self.source.as_str() {
            "claude_usage_oauth" | "codex_rate_limits" | "agy_usage" => 2,
            _ => 1,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BillingUnit {
    Tokens,
    Images,
    Megapixels,
    Characters,
    Seconds,
    Requests,
}

impl BillingUnit {
    pub fn noun(self) -> &'static str {
        match self {
            Self::Tokens => "token",
            Self::Images => "image",
            Self::Megapixels => "megapixel",
            Self::Characters => "character",
            Self::Seconds => "second",
            Self::Requests => "request",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Charge {
    Input,
    Output,
    CacheRead,
    CacheWrite,
    Reasoning,
    Request,
    WebSearch,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Meter {
    pub charge: Charge,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modality: Option<Modality>,
    pub unit: BillingUnit,
}

impl Meter {
    pub fn tokens(charge: Charge) -> Self {
        Self {
            charge,
            modality: None,
            unit: BillingUnit::Tokens,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Measure {
    pub meter: Meter,
    pub quantity: u64,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MeteredUsage {
    #[serde(default)]
    pub measures: Vec<Measure>,
    #[serde(default)]
    pub cost_usd: Option<f64>,
}

impl MeteredUsage {
    pub fn from_prompt(
        prompt_tokens: Option<u64>,
        cached_input_tokens: Option<u64>,
        output_tokens: Option<u64>,
        cost_usd: Option<f64>,
    ) -> Self {
        let input =
            prompt_tokens.map(|prompt| prompt.saturating_sub(cached_input_tokens.unwrap_or(0)));
        Self {
            measures: [
                (Charge::Input, input),
                (Charge::CacheRead, cached_input_tokens),
                (Charge::Output, output_tokens),
            ]
            .into_iter()
            .filter_map(|(charge, quantity)| {
                Some(Measure {
                    meter: Meter::tokens(charge),
                    quantity: quantity?,
                })
            })
            .collect(),
            cost_usd,
        }
    }

    pub fn combine(mut self, other: Self) -> Self {
        for measure in other.measures {
            match self
                .measures
                .iter_mut()
                .find(|mine| mine.meter == measure.meter)
            {
                Some(mine) => mine.quantity = mine.quantity.saturating_add(measure.quantity),
                None => self.measures.push(measure),
            }
        }
        self.cost_usd = match (self.cost_usd, other.cost_usd) {
            (Some(a), Some(b)) => Some(a + b),
            (a, b) => a.or(b),
        };
        self
    }

    pub fn quantity(&self, charge: Charge, unit: BillingUnit) -> Option<u64> {
        self.measures
            .iter()
            .filter(|measure| measure.meter.charge == charge && measure.meter.unit == unit)
            .map(|measure| measure.quantity)
            .reduce(u64::saturating_add)
    }

    pub fn prompt_tokens(&self) -> Option<u64> {
        [Charge::Input, Charge::CacheRead, Charge::CacheWrite]
            .into_iter()
            .filter_map(|charge| self.quantity(charge, BillingUnit::Tokens))
            .reduce(u64::saturating_add)
    }

    pub fn with_cost(self, cost_usd: Option<f64>) -> Self {
        Self { cost_usd, ..self }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_agent_reads_an_email_labelled_account_by_its_id() {
        assert_eq!(agent_account_name("acc_1", "ada@example.com"), "acc_1");
        assert_eq!(agent_account_name("acc_1", " "), "acc_1");
        assert_eq!(agent_account_name("acc_1", "Team key"), "Team key");
    }

    #[test]
    fn a_meter_serializes_its_modality_only_when_it_names_one() {
        assert_eq!(
            serde_json::to_value(Meter::tokens(Charge::CacheRead)).unwrap(),
            serde_json::json!({"charge": "cacheRead", "unit": "tokens"})
        );
        let image_out = Meter {
            charge: Charge::Output,
            modality: Some(Modality::Image),
            unit: BillingUnit::Tokens,
        };
        let json = serde_json::to_value(&image_out).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"charge": "output", "modality": "image", "unit": "tokens"})
        );
        assert_eq!(serde_json::from_value::<Meter>(json).unwrap(), image_out);
    }

    #[test]
    fn a_quantity_sums_its_charge_across_modalities_and_is_absent_when_unmeasured() {
        let usage = MeteredUsage {
            measures: vec![
                Measure {
                    meter: Meter::tokens(Charge::Output),
                    quantity: 40,
                },
                Measure {
                    meter: Meter {
                        charge: Charge::Output,
                        modality: Some(Modality::Image),
                        unit: BillingUnit::Tokens,
                    },
                    quantity: 1290,
                },
                Measure {
                    meter: Meter {
                        charge: Charge::Output,
                        modality: Some(Modality::Image),
                        unit: BillingUnit::Images,
                    },
                    quantity: 1,
                },
                Measure {
                    meter: Meter::tokens(Charge::CacheRead),
                    quantity: 0,
                },
            ],
            cost_usd: None,
        };
        assert_eq!(
            usage.quantity(Charge::Output, BillingUnit::Tokens),
            Some(1330)
        );
        assert_eq!(usage.quantity(Charge::Output, BillingUnit::Images), Some(1));
        assert_eq!(
            usage.quantity(Charge::CacheRead, BillingUnit::Tokens),
            Some(0)
        );
        assert_eq!(usage.quantity(Charge::Input, BillingUnit::Tokens), None);
    }

    #[test]
    fn the_prompt_is_every_input_side_token() {
        let measure = |charge, quantity| Measure {
            meter: Meter::tokens(charge),
            quantity,
        };
        let usage = MeteredUsage {
            measures: vec![
                measure(Charge::Input, 12),
                measure(Charge::CacheRead, 900),
                measure(Charge::CacheWrite, 100),
                measure(Charge::Output, 5),
            ],
            cost_usd: Some(0.5),
        };
        assert_eq!(usage.prompt_tokens(), Some(1012));
        assert_eq!(MeteredUsage::default().prompt_tokens(), None);
    }

    #[test]
    fn a_reported_prompt_splits_its_cache_reads_out_of_input() {
        let tokens = |usage: &MeteredUsage, charge| usage.quantity(charge, BillingUnit::Tokens);
        let cached = MeteredUsage::from_prompt(Some(1000), Some(300), None, None);
        assert_eq!(tokens(&cached, Charge::Input), Some(700));
        assert_eq!(tokens(&cached, Charge::CacheRead), Some(300));
        assert_eq!(tokens(&cached, Charge::Output), None);
        assert_eq!(cached.prompt_tokens(), Some(1000));

        let unreported = MeteredUsage::from_prompt(Some(1000), None, None, None);
        assert_eq!(tokens(&unreported, Charge::Input), Some(1000));
        assert_eq!(tokens(&unreported, Charge::CacheRead), None);

        let zero = MeteredUsage::from_prompt(Some(1000), Some(0), None, None);
        assert_eq!(tokens(&zero, Charge::CacheRead), Some(0));
    }

    #[test]
    fn combined_usage_sums_what_was_measured_and_leaves_the_rest_absent() {
        let tokens = |usage: &MeteredUsage, charge| usage.quantity(charge, BillingUnit::Tokens);
        let combined = MeteredUsage::from_prompt(Some(100), Some(0), None, Some(0.25))
            .combine(MeteredUsage::from_prompt(Some(50), Some(0), None, None));
        assert_eq!(tokens(&combined, Charge::Input), Some(150));
        assert_eq!(tokens(&combined, Charge::CacheRead), Some(0));
        assert_eq!(tokens(&combined, Charge::Output), None);
        assert_eq!(combined.measures.len(), 2);
        assert_eq!(combined.cost_usd, Some(0.25));

        let summed = MeteredUsage::from_prompt(Some(100), Some(40), None, Some(0.25))
            .combine(MeteredUsage::from_prompt(Some(100), None, None, Some(0.5)));
        assert_eq!(tokens(&summed, Charge::CacheRead), Some(40));
        assert_eq!(summed.prompt_tokens(), Some(200));
        assert_eq!(summed.cost_usd, Some(0.75));

        let nothing = MeteredUsage::default().combine(MeteredUsage::default());
        assert_eq!(nothing, MeteredUsage::default());
    }

    #[test]
    fn unsupported_and_error_snapshots_do_not_claim_a_capture_time() {
        assert_eq!(
            ProviderUsageSnapshot::unsupported("ollama", "ollama_usage", "unsupported").captured_at,
            0
        );
        assert_eq!(
            ProviderUsageSnapshot::error("claude", "claude_usage", "failed", None).captured_at,
            0
        );
    }

    fn snapshot(source: &str) -> ProviderUsageSnapshot {
        ProviderUsageSnapshot {
            backend: "claude".to_string(),
            source: source.to_string(),
            captured_at: 0,
            windows: Vec::new(),
            credits: None,
            reset_credits: None,
            error: None,
            error_kind: None,
            unsupported_reason: None,
            raw: None,
            model_breakdown: None,
        }
    }

    #[test]
    fn model_breakdown_serializes_camel_case_and_omits_when_absent() {
        let mut snap = snapshot("openrouter_generation");
        snap.model_breakdown = Some(vec![ProviderModelUsageRow {
            model: "anthropic/claude".to_string(),
            cost_usd: 0.1234,
            tokens: Some(2000),
            runs: Some(3),
        }]);
        let json = serde_json::to_value(&snap).unwrap();
        assert_eq!(json["modelBreakdown"][0]["model"], "anthropic/claude");
        assert_eq!(json["modelBreakdown"][0]["costUsd"], 0.1234);
        assert_eq!(json["modelBreakdown"][0]["tokens"], 2000);
        assert_eq!(json["modelBreakdown"][0]["runs"], 3);

        let without = snapshot("claude_usage_oauth");
        let json = serde_json::to_value(&without).unwrap();
        assert!(json.get("modelBreakdown").is_none());
    }

    fn test_window(
        id: &str,
        scope: ProviderUsageScope,
        scope_target: Option<&str>,
    ) -> ProviderUsageWindow {
        ProviderUsageWindow {
            id: id.to_string(),
            label: format!("{id} label"),
            scope,
            scope_target: scope_target.map(str::to_string),
            used_percent: 0.0,
            remaining_percent: 100.0,
            resets_at: Some(9_999),
            reset_at_text: None,
            window_duration_mins: None,
        }
    }

    #[test]
    fn family_keys_are_stable_across_providers_that_name_windows_differently() {
        assert_eq!(
            test_window("secondary", ProviderUsageScope::Weekly, None)
                .family()
                .key,
            "weekly"
        );

        let fable = test_window(
            "weekly_scoped-fable",
            ProviderUsageScope::Weekly,
            Some("Fable"),
        )
        .family();
        assert_eq!(fable.key, "weekly:fable");

        let mut rolling = test_window("primary", ProviderUsageScope::RollingWindow, None);
        rolling.window_duration_mins = Some(300);
        rolling.label = "5-hour window".to_string();

        let mut hourly = rolling.clone();
        hourly.window_duration_mins = Some(60);
        assert_ne!(hourly.family().key, rolling.family().key);
    }

    #[test]
    fn a_model_scoped_window_constrains_its_own_family_only() {
        let fable = test_window(
            "weekly_scoped-fable",
            ProviderUsageScope::Weekly,
            Some("Fable"),
        );
        assert!(fable.matches_model(Some("claude-fable-1")));
        assert!(fable.matches_model(Some("Fable")));
        assert!(!fable.matches_model(Some("claude-opus-4-1")));
        assert!(fable.matches_model(None));
        assert!(test_window("weekly_all", ProviderUsageScope::Weekly, None)
            .matches_model(Some("claude-opus-4-1")));
    }

    #[test]
    fn an_empty_model_scope_never_constrains_a_launch() {
        assert!(!model_scope_matches("", "opus"));
        assert!(!model_scope_matches("Fable", ""));
    }

    #[test]
    fn a_rolled_over_window_stops_speaking_for_the_account() {
        let mut window = test_window("session", ProviderUsageScope::Session, None);
        window.resets_at = Some(1_000);
        assert!(window.is_live_at(0, 999));
        assert!(!window.is_live_at(0, 1_000));

        window.resets_at = None;
        assert!(window.is_live_at(0, 10_000));

        let mut legacy = test_window("claude", ProviderUsageScope::RollingWindow, None);
        legacy.resets_at = None;
        assert!(legacy.is_live_at(0, 299));
        assert!(!legacy.is_live_at(0, 300));
    }

    #[test]
    fn panel_rank_prefers_rich_probe_sources_over_coarse_live() {
        assert_eq!(snapshot("claude_usage_oauth").panel_rank(), 2);
        assert_eq!(snapshot("codex_rate_limits").panel_rank(), 2);
        assert_eq!(snapshot("claude_rate_limit_event").panel_rank(), 1);
    }

    #[test]
    fn a_failure_recorded_beside_real_windows_keeps_their_rank() {
        let mut retained = snapshot("claude_usage_oauth");
        retained.windows = vec![test_window("session", ProviderUsageScope::Session, None)];
        retained.error = Some("the last refresh failed".to_string());
        assert_eq!(retained.panel_rank(), 2);
    }

    #[test]
    fn panel_rank_zero_for_error_and_unsupported() {
        assert_eq!(
            ProviderUsageSnapshot::error("claude", "claude_usage_oauth", "boom", None).panel_rank(),
            0
        );
        assert_eq!(
            ProviderUsageSnapshot::unsupported("claude", "claude_usage_oauth", "nope").panel_rank(),
            0
        );
    }
}
