use cairn_common::wire_vocabulary::intersect_platforms;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

use super::schema::ProjectSettingsFile;
use crate::models::CheckCommand;

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LandingSettings {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub identifiers: BTreeMap<String, LandingIdentifier>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub merge: Vec<LandingMergeRule>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub regenerate: Vec<LandingRegenerateRule>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LandingRegenerateRule {
    pub paths: Vec<String>,
    pub regenerate: String,
    pub check: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor: Option<cairn_common::executor_protocol::ExecutorSelector>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane: Option<String>,
}

impl LandingRegenerateRule {
    pub(super) fn validate(&self) -> Result<(), String> {
        if self.paths.iter().all(|path| path.trim().is_empty()) {
            return Err("a regenerate rule names the `paths` it covers".into());
        }
        if self.regenerate.trim().is_empty() {
            return Err("a regenerate rule names its `regenerate` command".into());
        }
        if self.check.trim().is_empty() {
            return Err("a regenerate rule names its `check` command".into());
        }
        if self.timeout == Some(0) {
            return Err("a regenerate rule's `timeout` is a positive number of seconds".into());
        }
        Ok(())
    }

    pub(super) fn validate_placement(
        &self,
        checks: Option<&HashMap<String, CheckCommand>>,
    ) -> Result<(), String> {
        let (Some(lane), Some(selector)) = (self.lane.as_deref(), self.executor.as_ref()) else {
            return Ok(());
        };
        let Some(platform) = selector.platform_label() else {
            return Ok(());
        };
        let Some(platforms) = checks
            .and_then(|checks| checks.get(lane))
            .and_then(|check| check.verdict_platforms.as_ref())
        else {
            return Ok(());
        };
        let wanted: Vec<String> = selector
            .platforms()
            .iter()
            .map(|platform| platform.to_ascii_lowercase())
            .collect();
        if platforms.is_empty() || !intersect_platforms(platforms, &wanted).is_empty() {
            return Ok(());
        }
        let key = if selector.os.is_some() { "os" } else { "arch" };
        Err(format!(
            "`executor.{key}: {platform}` is outside `verdictPlatforms` [{}] of its proving lane `{lane}`; \
             a regeneration is placed only where that lane's verdict counts",
            platforms.join(", ")
        ))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LandingIdentifier {
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub directory: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdentifierRule {
    NumberedFile { directory: String, width: usize },
    VersionHeading { file: String, anchor: String },
}

impl LandingIdentifier {
    pub fn rule(&self) -> Result<Option<IdentifierRule>, String> {
        match self.kind.as_str() {
            "numbered-file" => match (&self.directory, self.width) {
                (Some(directory), width) => Ok(Some(IdentifierRule::NumberedFile {
                    directory: directory.trim_end_matches('/').to_string(),
                    width: width.unwrap_or(4),
                })),
                (None, _) => Err("a `numbered-file` identifier names its `directory`".into()),
            },
            "version-heading" => match (&self.file, &self.anchor) {
                (Some(file), Some(anchor)) => Ok(Some(IdentifierRule::VersionHeading {
                    file: file.clone(),
                    anchor: anchor.clone(),
                })),
                _ => Err("a `version-heading` identifier names its `file` and `anchor`".into()),
            },
            _ => Ok(None),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LandingMergeRule {
    pub paths: Vec<String>,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LandingMergeKind {
    OrderedSet,
    VersionParagraphs,
}

impl LandingMergeRule {
    pub fn merge_kind(&self) -> Option<LandingMergeKind> {
        match self.kind.as_str() {
            "ordered-set" => Some(LandingMergeKind::OrderedSet),
            "version-paragraphs" => Some(LandingMergeKind::VersionParagraphs),
            _ => None,
        }
    }
}

pub fn landing_from(file: &ProjectSettingsFile) -> LandingSettings {
    file.landing.clone().unwrap_or_default()
}
