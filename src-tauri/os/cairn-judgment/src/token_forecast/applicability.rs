use std::sync::LazyLock;

use regex::Regex;

use super::contract::{ForecastRequest, NotApplicable, NotApplicableReason};

pub const ANTHROPIC: &str = "anthropic";
pub const OPENAI: &str = "openai";
const COORDINATOR: &str = "coordinator";

const FAMILY_PREFIXES: &[(&str, &str)] = &[
    ("deepseek", "deepseek"),
    ("dsv", "deepseek"),
    ("qwen", "qwen"),
    ("gemma", "google"),
    ("gemini", "google"),
    ("glm", "zhipu"),
    ("z-ai", "zhipu"),
    ("kimi", "moonshot"),
    ("moonshot", "moonshot"),
];

pub fn maker(model: Option<&str>) -> Option<String> {
    static OPENAI_LEAF: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^(gpt|codex|o\d)\b").expect("valid regex"));
    static ANTHROPIC_LEAF: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"opus|sonnet|haiku|fable|mythos|claude").expect("valid regex")
    });
    let lowered = model.unwrap_or("").trim().to_lowercase();
    let m = lowered.trim_start_matches('~');
    if m.is_empty() {
        return None;
    }
    if m == ANTHROPIC || m == OPENAI {
        return Some(m.to_string());
    }
    let leaf = m.rsplit('/').next().unwrap_or(m);
    if OPENAI_LEAF.is_match(leaf) || leaf.starts_with("gpt-") {
        return Some(OPENAI.to_string());
    }
    if ANTHROPIC_LEAF.is_match(leaf) {
        return Some(ANTHROPIC.to_string());
    }
    let vendor = m.split('/').next().unwrap_or(m);
    for name in [leaf, vendor] {
        for (prefix, family) in FAMILY_PREFIXES {
            if name.starts_with(prefix) {
                return Some((*family).to_string());
            }
        }
    }
    if m.starts_with("custom:") {
        return Some("custom".to_string());
    }
    Some(if m.contains('/') {
        vendor.to_string()
    } else {
        leaf.split(['-', '.', ':'])
            .next()
            .unwrap_or(leaf)
            .to_string()
    })
}

pub fn filing_maker(request: &ForecastRequest) -> Option<String> {
    maker(request.filing_maker.as_deref()).or_else(|| maker(request.filing_model.as_deref()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Applicability {
    Applies { maker: String },
    NotApplicable(NotApplicable),
}

pub fn check(request: &ForecastRequest) -> Applicability {
    let refuse =
        |reason, detail: String| Applicability::NotApplicable(NotApplicable { reason, detail });
    let Some(maker) = filing_maker(request) else {
        return refuse(
            NotApplicableReason::MakerUnknown,
            "no filing maker or model was given".to_string(),
        );
    };
    if maker != ANTHROPIC {
        return refuse(
            NotApplicableReason::MakerNotAnthropic,
            // WHY: The validation population is keyed to the first step's model, not the filing agent's.
            format!("its first step's model is made by {maker}, and the forecaster is validated only on issues whose first step runs an Anthropic model"),
        );
    }
    if request
        .first_step_role
        .as_deref()
        .is_some_and(|role| role.trim().eq_ignore_ascii_case(COORDINATOR))
        || request
            .first_step_addons
            .iter()
            .any(|id| id.eq_ignore_ascii_case("coordinate"))
    {
        return refuse(
            NotApplicableReason::CoordinatorRole,
            "a coordinator's own tokens are not predictable from its text".to_string(),
        );
    }
    if request.title.trim().is_empty() && request.description.trim().is_empty() {
        return refuse(
            NotApplicableReason::EmptyText,
            "the issue has no title or description".to_string(),
        );
    }
    Applicability::Applies { maker }
}
