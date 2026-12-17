//! Common types used across the application.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Model identifier for any agent backend.
///
/// A thin wrapper around a string that works uniformly across backends.
/// Well-known aliases (sonnet, opus, haiku) are provided as constants,
/// but any string is accepted — the backend interprets it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(transparent)]
pub struct Model(String);

impl Model {
    // Well-known Claude aliases
    pub const SONNET: &str = "sonnet";
    pub const OPUS: &str = "opus";
    pub const HAIKU: &str = "haiku";
    pub const FABLE: &str = "fable";
    pub const GPT_5_6_SOL: &str = "gpt-5.6-sol";
    pub const GPT_5_6_TERRA: &str = "gpt-5.6-terra";
    pub const GPT_5_6_LUNA: &str = "gpt-5.6-luna";

    pub fn new(s: impl Into<String>) -> Self {
        Self(s.into())
    }

    /// The raw model identifier string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for Model {
    fn default() -> Self {
        Self(Self::SONNET.to_owned())
    }
}

impl std::fmt::Display for Model {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::str::FromStr for Model {
    type Err = std::convert::Infallible;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(s.to_owned()))
    }
}

impl From<&str> for Model {
    fn from(s: &str) -> Self {
        Self(s.to_owned())
    }
}

impl From<String> for Model {
    fn from(s: String) -> Self {
        Self(s)
    }
}

/// One option of the single model dropdown: a concrete model bound to the
/// backend that serves it.
///
/// Model and backend are not independent axes — every option a user picks fully
/// determines its backend, so a resolved choice travels as one atomic value
/// everywhere it appears. `RuntimeExtras` stays separate, being genuinely
/// orthogonal. No code path holds a free-floating model next to a separate
/// backend; the pair is always this struct.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ModelSelection {
    pub backend: String,
    pub model: Model,
}

impl ModelSelection {
    pub fn new(backend: impl Into<String>, model: Model) -> Self {
        Self {
            backend: backend.into(),
            model,
        }
    }
}

/// Merge type for pull requests
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "lowercase")]
pub enum MergeType {
    Merge,
    #[default]
    Squash,
    Rebase,
}

impl std::fmt::Display for MergeType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MergeType::Merge => write!(f, "merge"),
            MergeType::Squash => write!(f, "squash"),
            MergeType::Rebase => write!(f, "rebase"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preset_to_extras_maps_all_fields() {
        let preset = Preset {
            model: Model::new("sonnet"),
            options: HashMap::from([
                (
                    "reasoningEffort".to_string(),
                    PresetOptionValue::Str("high".to_string()),
                ),
                ("fastMode".to_string(), PresetOptionValue::Bool(true)),
            ]),
        };
        let extras = preset.to_extras();
        assert_eq!(extras.reasoning_effort, Some("high".to_string()));
        assert_eq!(extras.service_tier, Some("priority".to_string()));
    }

    #[test]
    fn preset_legacy_fields_migrate_to_options_and_drop_budget() {
        let json = r#"{
            "model": "sonnet",
            "reasoningEffort": "high",
            "maxThinkingTokens": 31999
        }"#;

        let preset: Preset = serde_json::from_str(json).unwrap();
        assert_eq!(
            preset
                .options
                .get("reasoningEffort")
                .and_then(PresetOptionValue::as_str),
            Some("high")
        );

        let serialized = serde_json::to_string(&preset).unwrap();
        assert!(serialized.contains("options"));
    }
}

/// A single preset: concrete model + backend-specific options.
///
/// Presets are configured per-backend per-tier in workspace settings.
/// Example: `codex/md` → `{ model: "gpt-5.6-terra", options: { reasoningEffort: "medium" } }`
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", from = "PresetFile")]
pub struct Preset {
    pub model: Model,
    #[serde(skip_serializing_if = "HashMap::is_empty", default)]
    pub options: HashMap<String, PresetOptionValue>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum PresetOptionValue {
    Str(String),
    Bool(bool),
    Int(i64),
}

impl PresetOptionValue {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            PresetOptionValue::Str(value) => Some(value),
            _ => None,
        }
    }

    fn as_bool(&self) -> Option<bool> {
        match self {
            PresetOptionValue::Bool(value) => Some(*value),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PresetFile {
    model: Model,
    #[serde(default)]
    options: Option<HashMap<String, PresetOptionValue>>,
    #[serde(default)]
    reasoning_effort: Option<String>,
    #[serde(default)]
    max_thinking_tokens: Option<i32>,
}

impl From<PresetFile> for Preset {
    fn from(file: PresetFile) -> Self {
        let mut options = file.options.unwrap_or_default();
        if let Some(effort) = file.reasoning_effort {
            options
                .entry("reasoningEffort".to_string())
                .or_insert(PresetOptionValue::Str(effort));
        }
        let _ = file.max_thinking_tokens; // Intentionally discarded.
        Preset {
            model: file.model,
            options,
        }
    }
}

impl Preset {
    /// Convert this preset's options into backend runtime extras.
    pub fn to_extras(&self) -> RuntimeExtras {
        RuntimeExtras {
            max_thinking_tokens: None,
            reasoning_effort: self
                .options
                .get("reasoningEffort")
                .and_then(PresetOptionValue::as_str)
                .map(str::to_string),
            service_tier: self
                .options
                .get("serviceTier")
                .and_then(PresetOptionValue::as_str)
                .map(str::to_string)
                .or_else(|| {
                    self.options
                        .get("fastMode")
                        .and_then(PresetOptionValue::as_bool)
                        .filter(|enabled| *enabled)
                        .map(|_| "priority".to_string())
                }),
        }
    }
}

/// Backend-specific runtime parameters.
///
/// These can be set at the agent level and override workspace defaults.
/// Both Claude and Codex now select reasoning via `reasoning_effort`
/// (Claude's CLI replaced `--max-thinking-tokens` with `--effort`).
/// `max_thinking_tokens` is retained only for backward-compatible
/// deserialization of older Claude presets; it is no longer sent to the CLI.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeExtras {
    /// Legacy Claude budget — deserialized for compat, mapped to effort "high".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_thinking_tokens: Option<i32>,
    /// Reasoning effort ("low", "medium", "high", "xhigh", "max"; None = backend default)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    /// Service tier request id. Codex fast mode uses "priority".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service_tier: Option<String>,
}

/// Detail level for tool call display in chat transcripts
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "lowercase")]
pub enum ToolDetailLevel {
    Compact,
    #[default]
    Blurb,
    Full,
}

impl std::fmt::Display for ToolDetailLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ToolDetailLevel::Compact => write!(f, "compact"),
            ToolDetailLevel::Blurb => write!(f, "blurb"),
            ToolDetailLevel::Full => write!(f, "full"),
        }
    }
}

/// Base text scale for transcript markdown.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum TranscriptTextSize {
    Small,
    #[default]
    Default,
    Large,
    Largest,
}

/// Vertical rhythm preset for transcript markdown.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum TranscriptDensity {
    Compact,
    #[default]
    Comfortable,
    Relaxed,
}

/// Display mode for thinking blocks in chat transcripts
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "lowercase")]
pub enum ThinkingDisplayMode {
    #[default]
    Collapsed,
    Full,
}

impl std::fmt::Display for ThinkingDisplayMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ThinkingDisplayMode::Collapsed => write!(f, "collapsed"),
            ThinkingDisplayMode::Full => write!(f, "full"),
        }
    }
}

impl std::str::FromStr for MergeType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "merge" => Ok(MergeType::Merge),
            "squash" => Ok(MergeType::Squash),
            "rebase" => Ok(MergeType::Rebase),
            _ => Err(format!("Unknown merge type: {}", s)),
        }
    }
}
