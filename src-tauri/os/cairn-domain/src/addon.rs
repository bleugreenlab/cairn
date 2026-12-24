use serde::{Deserialize, Serialize};

use crate::{allotment::AllotmentEntry, ConfirmPolicy};

#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AddonFrontmatter {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bundles: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<Vec<AllotmentEntry>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegate: Option<AddonDelegate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact: Option<AddonArtifact>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AddonDelegate {
    pub agent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<Vec<AllotmentEntry>>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AddonArtifact {
    pub name: String,
    pub schema: serde_json::Value,
    pub confirm_policy: ConfirmPolicy,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PinnedAddon {
    pub id: String,
    pub address: String,
    pub revision: String,
    pub frontmatter: AddonFrontmatter,
    pub body: String,
}
