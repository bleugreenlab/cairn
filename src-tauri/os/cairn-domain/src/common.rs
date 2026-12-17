use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(transparent)]
pub struct Model(String);

impl Model {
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
    #[allow(
        dead_code,
        reason = "presets written before effort replaced the thinking budget carry this key; it is accepted and ignored"
    )]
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
        Preset {
            model: file.model,
            options,
        }
    }
}

impl Preset {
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

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeExtras {
    // WHY: older Claude presets and launch rows carry this budget; the Claude backend
    // reads it as effort high and never passes it to the CLI.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_thinking_tokens: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service_tier: Option<String>,
}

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

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum TranscriptTextSize {
    Small,
    #[default]
    Default,
    Large,
    Largest,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum TranscriptDensity {
    Compact,
    #[default]
    Comfortable,
    Relaxed,
}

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
