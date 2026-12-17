use std::collections::HashMap;

use crate::models::{Model, Preset, PresetOptionValue};

// WHY: frozen input to the one-time conversion to `models`; these stay exactly
// as shipped so a later conversion reads the grid an earlier one would have.
pub const LEGACY_TIERS: &[&str] = &["sm", "md", "lg"];

fn reasoning_options(effort: Option<&str>) -> HashMap<String, PresetOptionValue> {
    effort
        .map(|value| {
            HashMap::from([(
                "reasoningEffort".to_string(),
                PresetOptionValue::Str(value.to_string()),
            )])
        })
        .unwrap_or_default()
}

fn cell(model: &str, effort: Option<&str>) -> Preset {
    Preset {
        model: Model::new(model),
        options: reasoning_options(effort),
    }
}

fn tiers(cells: [(&str, Preset); 3]) -> HashMap<String, Preset> {
    cells
        .into_iter()
        .map(|(tier, preset)| (tier.to_string(), preset))
        .collect()
}

pub fn default_claude_presets(legacy_thinking_enabled: Option<i32>) -> HashMap<String, Preset> {
    let effort = legacy_thinking_enabled.map(|_| "high");
    tiers([
        ("sm", cell(Model::HAIKU, None)),
        ("md", cell(Model::SONNET, effort)),
        ("lg", cell(Model::OPUS, effort)),
    ])
}

fn default_codex_presets() -> HashMap<String, Preset> {
    tiers([
        ("sm", cell(Model::GPT_5_6_LUNA, Some("low"))),
        ("md", cell(Model::GPT_5_6_TERRA, Some("medium"))),
        ("lg", cell(Model::GPT_5_6_SOL, Some("ultra"))),
    ])
}

fn default_openrouter_presets() -> HashMap<String, Preset> {
    tiers([
        ("sm", cell("openrouter/auto", None)),
        (
            "md",
            cell("~anthropic/claude-sonnet-latest", Some("medium")),
        ),
        ("lg", cell("~openai/gpt-latest", Some("high"))),
    ])
}

// WHY: no DeepSeek cell: those models are China-hosted behind a per-workspace
// opt-in, so a default naming one fails for everyone else.
fn default_opencode_presets() -> HashMap<String, Preset> {
    tiers([
        ("sm", cell("mimo-v2.5", None)),
        ("md", cell("glm-5.2", Some("high"))),
        ("lg", cell("kimi-k3", Some("max"))),
    ])
}

// WHY: Google publishes no capability order for the Gemini 4 models agy
// serves, so their tiers follow their published price.
fn default_agy_presets() -> HashMap<String, Preset> {
    tiers([
        ("sm", cell("gemini-4-hydrogen", None)),
        ("md", cell("gemini-4-neon", None)),
        ("lg", cell("gemini-4-carbon", None)),
    ])
}

pub fn default_grid(max_thinking: Option<i32>) -> HashMap<String, HashMap<String, Preset>> {
    HashMap::from([
        ("claude".to_string(), default_claude_presets(max_thinking)),
        ("codex".to_string(), default_codex_presets()),
        ("openrouter".to_string(), default_openrouter_presets()),
        (
            cairn_models_types::catalog::OPENCODE_BACKEND_KEY.to_string(),
            default_opencode_presets(),
        ),
        (
            cairn_models_types::catalog::AGY_BACKEND_KEY.to_string(),
            default_agy_presets(),
        ),
    ])
}

pub fn tier_defaults_from_single_backend(
    backend: &str,
    tiers: &[String],
) -> HashMap<String, String> {
    tiers
        .iter()
        .map(|tier| (tier.clone(), backend.to_string()))
        .collect()
}
