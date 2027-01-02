use serde::{Deserialize, Serialize};

use super::workspace::load_settings_file;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CheckInScoringMode {
    #[default]
    FlaggedFilesOnly,
    AllEditedAndFlagged,
}

impl CheckInScoringMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FlaggedFilesOnly => "flagged-files-only",
            Self::AllEditedAndFlagged => "all-edited-and-flagged",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ScoreAggregation {
    #[default]
    Max,
    NoisyOr,
}

fn default_true() -> bool {
    true
}

fn default_check_in_answerer_model() -> Option<String> {
    Some("openrouter/liquid/d1.3-ultra".to_string())
}

fn default_small_pr_fallback_max_files() -> Option<usize> {
    Some(4)
}

fn default_max_untouched_reverse_importers() -> usize {
    12
}

fn default_calibrator_version() -> String {
    "uncalibrated".to_string()
}

fn default_per_unit_timeout_ms() -> u64 {
    60_000
}

fn default_eval_timeout_ms() -> u64 {
    120_000
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct CheckInRiskSettings {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_check_in_answerer_model")]
    pub answerer_model: Option<String>,
    #[serde(default)]
    pub scoring_mode: CheckInScoringMode,
    #[serde(default = "default_small_pr_fallback_max_files")]
    pub small_pr_fallback_max_files: Option<usize>,
    #[serde(default)]
    pub aggregation: ScoreAggregation,
    #[serde(default = "default_max_untouched_reverse_importers")]
    pub max_untouched_reverse_importers: usize,
    #[serde(default = "default_calibrator_version")]
    pub calibrator_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub calibrator_spec_path: Option<String>,
    #[serde(default = "default_per_unit_timeout_ms")]
    pub per_unit_timeout_ms: u64,
    #[serde(default = "default_eval_timeout_ms")]
    pub eval_timeout_ms: u64,
}

impl Default for CheckInRiskSettings {
    fn default() -> Self {
        Self {
            enabled: default_true(),
            answerer_model: default_check_in_answerer_model(),
            scoring_mode: CheckInScoringMode::default(),
            small_pr_fallback_max_files: default_small_pr_fallback_max_files(),
            aggregation: ScoreAggregation::default(),
            max_untouched_reverse_importers: default_max_untouched_reverse_importers(),
            calibrator_version: default_calibrator_version(),
            calibrator_spec_path: None,
            per_unit_timeout_ms: default_per_unit_timeout_ms(),
            eval_timeout_ms: default_eval_timeout_ms(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct JudgmentSettings {
    #[serde(default)]
    pub check_in_risk: CheckInRiskSettings,
}

pub fn load_judgment_settings(config_dir: &std::path::Path) -> JudgmentSettings {
    load_settings_file(config_dir)
        .ok()
        .and_then(|file| file.judgment)
        .unwrap_or_default()
}
