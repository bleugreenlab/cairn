use serde::{Deserialize, Serialize};
use std::fmt;

use super::repo_paths::validate_repo_relative;

pub const CONTRIBUTION_CHECK_PREFIX: &str = "contribution:";

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionSettings {
    pub body: ContributionBody,
    pub human_fields: Vec<ContributionHumanField>,
    pub checkboxes: ContributionCheckboxes,
    pub checks: Vec<ContributionCheck>,
    pub commits: ContributionCommits,
    pub links: ContributionLinks,
    pub draft: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionBody {
    pub source: ContributionBodySource,
    #[serde(
        default,
        deserialize_with = "deserialize_contribution_body_path",
        skip_serializing_if = "Option::is_none"
    )]
    pub path: Option<String>,
}

fn deserialize_contribution_body_path<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    Option::<String>::deserialize(deserializer)?
        .map(Some)
        .ok_or_else(|| serde::de::Error::custom("omit `path` instead of setting it to null"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ContributionBodySource {
    UpstreamTemplate,
    File,
    #[default]
    Freeform,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionHumanField {
    pub name: String,
    pub anchor: ContributionAnchor,
    pub obtain: ContributionObtain,
    pub required: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContributionAnchor {
    pub heading: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ContributionObtain {
    Operator,
    OperatorConfirmsAgentDraft,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ContributionCheckboxes {
    AgentFillsVerified,
    #[default]
    LeaveForOperator,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContributionCheck {
    pub name: String,
    pub command: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionCommits {
    pub shape: ContributionCommitShape,
    pub signoff: bool,
    pub message: ContributionCommitMessage,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch_prefix: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ContributionCommitShape {
    Squash,
    #[default]
    Preserve,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ContributionCommitMessage {
    #[default]
    Free,
    Conventional,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionLinks {
    pub issue: ContributionIssueLink,
    pub contributor_agreement: ContributorAgreement,
    pub ai_disclosure: ContributionDisclosure,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ContributionIssueLink {
    Required,
    Optional,
    #[default]
    None,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ContributorAgreement {
    #[default]
    None,
    Agreement(ContributorAgreementNote),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContributorAgreementNote {
    pub kind: ContributorAgreementKind,
    pub note: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ContributorAgreementKind {
    Cla,
    Dco,
}

impl Serialize for ContributorAgreement {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::None => serializer.serialize_str("none"),
            Self::Agreement(note) => note.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for ContributorAgreement {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct AgreementVisitor;

        impl<'de> serde::de::Visitor<'de> for AgreementVisitor {
            type Value = ContributorAgreement;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("the literal `none` or a contributor agreement mapping")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                if value == "none" {
                    Ok(ContributorAgreement::None)
                } else {
                    Err(E::unknown_variant(value, &["none"]))
                }
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<Self::Value, A::Error> {
                // WHY: an untagged enum would hide the map's unknown-key error
                // behind a variant mismatch.
                ContributorAgreementNote::deserialize(serde::de::value::MapAccessDeserializer::new(
                    map,
                ))
                .map(ContributorAgreement::Agreement)
            }
        }

        deserializer.deserialize_any(AgreementVisitor)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionDisclosure {
    pub required: bool,
    pub text: String,
}

impl ContributionSettings {
    pub(super) fn validate(&self) -> Result<(), String> {
        match (self.body.source, self.body.path.as_deref()) {
            (ContributionBodySource::Freeform, None) => {}
            (ContributionBodySource::Freeform, Some(_)) => {
                return Err("body.path must be omitted for freeform".into());
            }
            (_, None) => return Err("body.path is required for upstream-template and file".into()),
            (_, Some(path)) => {
                validate_repo_relative(path).map_err(|error| format!("body.path: {error}"))?;
                if path.contains(['\\', ':', '*', '?', '"', '<', '>', '|'])
                    || path.chars().any(char::is_control)
                    || path.split('/').any(nonportable_contribution_component)
                {
                    return Err("body.path must be a portable relative file path".into());
                }
            }
        }

        let mut field_names = std::collections::HashSet::new();
        for (index, field) in self.human_fields.iter().enumerate() {
            let name = field.name.trim();
            if name.is_empty() {
                return Err(format!("humanFields[{index}].name must not be blank"));
            }
            if !field_names.insert(name) {
                return Err(format!("humanFields[{index}].name duplicates `{name}`"));
            }
            if field.anchor.heading.trim().is_empty() {
                return Err(format!(
                    "humanFields[{index}].anchor.heading must not be blank"
                ));
            }
        }

        let mut check_names = std::collections::HashSet::new();
        for (index, check) in self.checks.iter().enumerate() {
            let name = check.name.trim();
            if name.is_empty() {
                return Err(format!("checks[{index}].name must not be blank"));
            }
            if name != check.name {
                return Err(format!(
                    "checks[{index}].name must not have surrounding whitespace"
                ));
            }
            if !check_names.insert(name) {
                return Err(format!("checks[{index}].name duplicates `{name}`"));
            }
            if check.command.trim().is_empty() {
                return Err(format!("checks[{index}].command must not be blank"));
            }
        }
        Ok(())
    }
}

fn nonportable_contribution_component(component: &str) -> bool {
    if component.is_empty() || component.ends_with(['.', ' ']) {
        return true;
    }
    let stem = component
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end()
        .to_ascii_uppercase();
    matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
        || stem
            .strip_prefix("COM")
            .or_else(|| stem.strip_prefix("LPT"))
            .is_some_and(|port| {
                matches!(
                    port,
                    "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
                )
            })
}
